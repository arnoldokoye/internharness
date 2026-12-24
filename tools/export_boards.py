#!/usr/bin/env python3
"""Export verified candidate boards from a read-only SQLite database into boards.csv."""

from __future__ import annotations

import argparse
import asyncio
import csv
import html
import io
import math
import os
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from internharness.registry import ATS, Board, parse_board

SOURCE_TAG = "board_universe"
WORKABLE_HOST = "apply.workable.com"
HOST_CONCURRENCY = 4
WORKABLE_CONCURRENCY = 1
WORKABLE_SPACING_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_429_RETRIES = 2

_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)
_ASHBY_SUFFIX_RE = re.compile(r"\s+jobs$", re.I)
# Real companies use these words too (Sandbox VR, Blueprint Test Prep), so names count only when they end with one.
_TEST_NAME_RE = re.compile(r"(?:^|[^a-z0-9])(?:test|demo|sandbox|staging|example)$", re.I)
_TEST_TOKEN_RE = re.compile(
    r"^(?:test|demo|sandbox|staging|example)(?:[^a-z0-9]|$)|(?:[^a-z0-9]|impl)(?:test|staging|example)$"
    r"|(?:demo|sandbox)$|^(?:lever|sales)demo",
    re.I,
)
# A second board for a company already listed, and services that repost other employers' jobs.
_SKIP_BOARDS = frozenset({"greenhouse:c3iot", "lever:jobgether", "workable:weekday-1"})
_FETCH_NAME_ATS = frozenset({"greenhouse", "lever", "ashby", "smartrecruiters", "workable"})
_GENERIC_TITLES = frozenset({
    "jobs",
    "careers",
    "internships",
    "not found",
    "page not found",
    "404",
    "404 not found",
    "404 page not found",
    "error",
    "ashby",
    "ashby jobs",
    "lever",
    "lever jobs",
    "greenhouse",
    "workable",
    "smartrecruiters",
    "job board",
    "open positions",
    "open roles",
    "current openings",
    "forbidden",
    "access denied",
    "bad gateway",
    "service unavailable",
    "loading",
    "just a moment...",
})


@dataclass(frozen=True)
class Candidate:
    board: Board
    token_raw: str
    db_company: str
    jobs: int
    us_tech: int


def clean_name(raw: str | None) -> str:
    if not isinstance(raw, str):
        return ""
    return " ".join(html.unescape(raw).split())


def is_generic_name(name: str) -> bool:
    low = name.lower()
    if low in _GENERIC_TITLES:
        return True
    return low.startswith(("404 ", "page not found", "not found"))


def is_test_board(name: str = "", token: str = "") -> bool:
    return bool(_TEST_NAME_RE.search(name) or _TEST_TOKEN_RE.search(token))


def poll_tier_for(ats: str, us_tech: int) -> str:
    if ats == "workday":
        return ""
    if ats == "workable":
        return "rotate"
    return "every" if us_tech > 0 else "rotate"


def parse_retry_after(value: str | None, attempt: int) -> float:
    if value:
        try:
            delay = float(value)
        except ValueError:
            try:
                parsed = parsedate_to_datetime(value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                delay = parsed.timestamp() - datetime.now(timezone.utc).timestamp()
            except (ValueError, TypeError, OverflowError):
                delay = None
        if delay is not None and math.isfinite(delay):
            return max(0.0, min(MAX_RETRY_AFTER_SECONDS, delay))
    return float(min(MAX_RETRY_AFTER_SECONDS, 2 ** attempt))


def _name_url(board: Board) -> str:
    token = board.token
    if board.ats == "greenhouse":
        return f"https://boards-api.greenhouse.io/v1/boards/{token}"
    if board.ats == "ashby":
        return f"https://jobs.ashbyhq.com/{token}"
    if board.ats == "lever":
        host = "jobs.eu.lever.co" if board.wd == "eu" else "jobs.lever.co"
        return f"https://{host}/{token}"
    if board.ats == "smartrecruiters":
        return f"https://api.smartrecruiters.com/v1/companies/{token}/postings?limit=1"
    if board.ats == "workable":
        return f"https://apply.workable.com/api/v1/widget/accounts/{token}"
    raise ValueError(f"unsupported ATS for name fetch: {board.ats}")


def _extract_title(html_text: str) -> str:
    match = _TITLE_RE.search(html_text)
    if not match:
        return ""
    return clean_name(match.group(1))


def _extract_board_name(ats: str, response: httpx.Response) -> tuple[str | None, str | None]:
    if response.status_code != 200:
        return None, f"http_{response.status_code}"
    if ats in {"greenhouse", "workable"}:
        try:
            data = response.json()
        except ValueError:
            return None, "invalid_json"
        if not isinstance(data, dict):
            return None, "invalid_json"
        name = clean_name(data.get("name"))
    elif ats == "smartrecruiters":
        try:
            data = response.json()
        except ValueError:
            return None, "invalid_json"
        content = data.get("content") if isinstance(data, dict) else None
        if not isinstance(content, list) or not content:
            return None, "no_postings"
        first = content[0] if isinstance(content[0], dict) else {}
        company = first.get("company") if isinstance(first.get("company"), dict) else {}
        name = clean_name(company.get("name"))
    elif ats == "ashby":
        title = _extract_title(response.text)
        name = _ASHBY_SUFFIX_RE.sub("", title).strip()
    elif ats == "lever":
        name = _extract_title(response.text)
    else:
        return None, "unsupported_ats"

    if not name:
        return None, "empty_name"
    if is_generic_name(name):
        return None, "generic_name"
    return name, None


async def fetch_company_names(
    candidates: list[Candidate],
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    workable_spacing: float = WORKABLE_SPACING_SECONDS,
    sleep=asyncio.sleep,
    clock=None,
) -> tuple[dict[str, str], Counter[str]]:
    """Fetch canonical company names from each ATS board with per-host concurrency and 429 retries."""
    names: dict[str, str] = {}
    skips: Counter[str] = Counter()

    to_fetch: list[Candidate] = []
    for cand in candidates:
        if cand.board.ats not in _FETCH_NAME_ATS:
            name = clean_name(cand.db_company)
            if not name:
                skips["empty_name"] += 1
            elif is_generic_name(name):
                skips["generic_name"] += 1
            elif is_test_board(name):
                skips["test_board"] += 1
            else:
                names[cand.board.key] = name
        else:
            to_fetch.append(cand)

    if not to_fetch:
        return names, skips

    host_sems: dict[str, asyncio.Semaphore] = defaultdict(lambda: asyncio.Semaphore(HOST_CONCURRENCY))
    host_sems[WORKABLE_HOST] = asyncio.Semaphore(WORKABLE_CONCURRENCY)
    ready_at: dict[str, float] = defaultdict(float)

    async def _get_with_retry(client: httpx.AsyncClient, url: str) -> httpx.Response | None:
        host = (urlsplit(url).hostname or "").lower()
        now_fn = clock if clock is not None else asyncio.get_running_loop().time
        for attempt in range(MAX_429_RETRIES + 1):
            async with host_sems[host]:
                wait = ready_at[host] - now_fn()
                if wait > 0:
                    await sleep(wait)
                try:
                    response = await client.get(url)
                except httpx.HTTPError:
                    return None
                finally:
                    if host == WORKABLE_HOST and workable_spacing > 0:
                        ready_at[host] = max(ready_at[host], now_fn() + workable_spacing)

            if response.status_code != 429:
                return response
            if attempt == MAX_429_RETRIES:
                return response
            delay = parse_retry_after(response.headers.get("Retry-After"), attempt)
            ready_at[host] = max(ready_at[host], now_fn() + delay)
            if delay > 0:
                await sleep(delay)
        return None

    async def _resolve_one(client: httpx.AsyncClient, cand: Candidate) -> tuple[str, str | None, str | None]:
        url = _name_url(cand.board)
        response = await _get_with_retry(client, url)
        if response is None:
            return cand.board.key, None, "http_error"
        name, reason = _extract_board_name(cand.board.ats, response)
        if reason is not None or name is None:
            return cand.board.key, None, reason or "empty_name"
        if is_test_board(name):
            return cand.board.key, None, "test_board"
        return cand.board.key, name, None

    client_kwargs: dict = {
        "headers": {"User-Agent": "InternHarness/0.1"},
        "timeout": httpx.Timeout(15, connect=8),
        "follow_redirects": True,
        "trust_env": False,
    }
    if transport is not None:
        client_kwargs["transport"] = transport

    async with httpx.AsyncClient(**client_kwargs) as client:
        resolved = await asyncio.gather(*(_resolve_one(client, cand) for cand in to_fetch))

    for key, name, reason in resolved:
        if reason is not None or name is None:
            skips[reason or "empty_name"] += 1
        else:
            names[key] = name
    return names, skips


def _read_db_rows(db_path: Path) -> list[tuple[str, str, str, int, int, int]]:
    db_uri = db_path.resolve().as_uri() + "?mode=ro"
    try:
        conn = sqlite3.connect(db_uri, uri=True)
    except sqlite3.Error as exc:
        raise RuntimeError(f"could not open SQLite database read-only ({type(exc).__name__})") from exc
    try:
        cur = conn.execute("SELECT ats, token, company, ok, jobs, us_tech FROM boards")
        return [
            (
                str(ats or "").strip().lower(),
                str(token or "").strip(),
                str(company or "").strip(),
                int(ok or 0),
                int(jobs or 0),
                int(us_tech or 0),
            )
            for ats, token, company, ok, jobs, us_tech in cur.fetchall()
        ]
    finally:
        conn.close()


def _format_csv_row(values: list[str], newline: str) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator=newline)
    writer.writerow(values)
    return buf.getvalue()


def _sort_key_for_row(row: dict[str, str]) -> tuple[str, str]:
    return (row["ats"].strip().lower(), row["token/tenant+site"].strip().lower())


def _load_registry_raw(registry_path: Path):
    raw_bytes = registry_path.read_bytes()
    has_bom = raw_bytes.startswith(b"\xef\xbb\xbf")
    text = raw_bytes.decode("utf-8-sig")
    newline = "\r\n" if "\r\n" in text else "\n"

    raw_lines = text.splitlines(keepends=True)
    if not raw_lines:
        raise ValueError("registry CSV is empty")
    header_line = raw_lines[0]
    fieldnames = next(csv.reader([header_line]))
    rows = list(csv.DictReader(io.StringIO(text)))

    if len(raw_lines) - 1 == len(rows):
        row_lines = raw_lines[1:]
    else:
        row_lines = [_format_csv_row([row.get(col, "") for col in fieldnames], newline) for row in rows]

    return has_bom, newline, header_line, fieldnames, rows, row_lines


def _write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="wb", dir=path.parent, prefix=f".{path.name}.", delete=False
    ) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            stream.close()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def export_boards(
    db_path: Path,
    registry_path: Path,
    *,
    limit: int | None = None,
    dry_run: bool = False,
    transport: httpx.AsyncBaseTransport | None = None,
    workable_spacing: float = WORKABLE_SPACING_SECONDS,
    sleep=asyncio.sleep,
    clock=None,
) -> dict:
    if limit is not None and limit < 0:
        raise ValueError("--limit must be nonnegative")

    has_bom, newline, header_line, fieldnames, existing_rows, existing_lines = _load_registry_raw(registry_path)
    has_poll_col = "poll" in fieldnames
    out_fieldnames = fieldnames if has_poll_col else [*fieldnames, "poll"]

    existing_keys: set[str] = set()
    existing_workday_tenants: set[str] = set()
    # The poller ignores rows marked unverified, so one that works now is turned back on in place.
    unverified: dict[str, int] = {}
    for index, row in enumerate(existing_rows):
        ats = row["ats"].strip().lower()
        ident = row["token/tenant+site"].strip()
        company = row["company"].strip() or ident
        try:
            board = parse_board(company, ats, ident)
        except ValueError:
            continue
        if ats != "workday" and row["verified_ok"].strip().lower() != "true":
            unverified.setdefault(board.key, index)
            continue
        existing_keys.add(board.key)
        if ats == "workday":
            existing_workday_tenants.add(board.token.lower())

    db_rows = _read_db_rows(db_path)

    # Index DB us_tech by Board.key for refreshing poll tiers on existing board_universe rows.
    db_us_tech_by_key: dict[str, int] = {}
    skips: Counter[str] = Counter()
    non_wd_candidates: dict[str, Candidate] = {}
    wd_candidates: dict[str, Candidate] = {}

    for ats, token, company, ok, jobs, us_tech in db_rows:
        if ats not in ATS:
            if ok == 1 and jobs > 0:
                skips["unsupported_ats"] += 1
            continue
        try:
            board = parse_board(company or token, ats, token)
        except ValueError:
            if ok == 1 and jobs > 0:
                skips["invalid_token"] += 1
            continue

        prev_us_tech = db_us_tech_by_key.get(board.key)
        if prev_us_tech is None or us_tech > prev_us_tech:
            db_us_tech_by_key[board.key] = us_tech

        if ok != 1 or jobs <= 0:
            continue
        if board.key in existing_keys:
            skips["already_in_registry"] += 1
            continue
        if is_test_board(token=token.split("/")[0]):
            skips["test_board"] += 1
            continue
        if board.key in _SKIP_BOARDS:
            skips["duplicate_or_repost_board"] += 1
            continue

        cand = Candidate(board=board, token_raw=token, db_company=company, jobs=jobs, us_tech=us_tech)
        if ats == "workday":
            tenant = board.token.lower()
            if tenant in existing_workday_tenants:
                skips["workday_tenant_exists"] += 1
                continue
            prev = wd_candidates.get(tenant)
            if prev is None:
                wd_candidates[tenant] = cand
            else:
                skips["workday_duplicate_tenant"] += 1
                cand_rank = (-cand.us_tech, -cand.jobs, cand.board.key)
                prev_rank = (-prev.us_tech, -prev.jobs, prev.board.key)
                if cand_rank < prev_rank:
                    wd_candidates[tenant] = cand
        else:
            prev = non_wd_candidates.get(board.key)
            if prev is None or (-cand.us_tech, -cand.jobs) < (-prev.us_tech, -prev.jobs):
                non_wd_candidates[board.key] = cand

    candidates = sorted(
        [*non_wd_candidates.values(), *wd_candidates.values()],
        key=lambda c: (c.board.ats, c.board.key),
    )
    if limit is not None:
        candidates = candidates[:limit]

    resolved_names, fetch_skips = asyncio.run(
        fetch_company_names(
            candidates,
            transport=transport,
            workable_spacing=workable_spacing,
            sleep=sleep,
            clock=clock,
        )
    )
    skips.update(fetch_skips)

    # Check if existing rows are already sorted by (ats, token/tenant+site).
    existing_sort_keys = [_sort_key_for_row(row) for row in existing_rows]
    was_sorted = existing_sort_keys == sorted(existing_sort_keys)

    # Prepare updated header and existing row lines (preserving exact bytes whenever possible).
    if has_poll_col:
        out_header = header_line
    else:
        body = header_line.rstrip("\r\n")
        eol = header_line[len(body):] or newline
        out_header = f"{body},poll{eol}"

    refreshed = 0
    out_entries: list[tuple[tuple[str, str], str]] = []
    reverified = {
        index: poll_tier_for(cand.board.ats, cand.us_tech)
        for cand in candidates
        if cand.board.key in resolved_names and (index := unverified.get(cand.board.key)) is not None
    }
    for index, (row, raw_line) in enumerate(zip(existing_rows, existing_lines)):
        if index in reverified:
            row.update(
                source=f"{row['source'].strip()}|{SOURCE_TAG}".strip("|"), verified_ok="true", poll=reverified[index]
            )
            raw_line = _format_csv_row([row.get(col, "") for col in out_fieldnames], newline)
            out_entries.append((_sort_key_for_row(row), raw_line))
            continue
        sort_key = _sort_key_for_row(row)
        ats = row["ats"].strip().lower()
        ident = row["token/tenant+site"].strip()
        new_poll = None
        source_tags = set(filter(None, (tag.strip() for tag in row["source"].split("|"))))
        if "extra_site" not in source_tags and SOURCE_TAG in source_tags:
            try:
                board = parse_board(row["company"].strip() or ident, ats, ident)
            except ValueError:
                board = None
            if board is not None and board.key in db_us_tech_by_key:
                expected_poll = poll_tier_for(ats, db_us_tech_by_key[board.key])
                current_poll = (row.get("poll") or "").strip().lower() if has_poll_col else ""
                if expected_poll != current_poll:
                    new_poll = expected_poll

        if new_poll is not None:
            refreshed += 1
            updated_row = dict(row)
            updated_row["poll"] = new_poll
            line_out = _format_csv_row([updated_row.get(col, "") for col in out_fieldnames], newline)
        elif has_poll_col:
            line_out = raw_line
        else:
            body = raw_line.rstrip("\r\n")
            eol = raw_line[len(body):] or newline
            line_out = f"{body},{eol}"
        out_entries.append((sort_key, line_out))

    added_by_ats: Counter[str] = Counter()
    added_by_tier: Counter[str] = Counter()
    new_entries: list[tuple[tuple[str, str], str]] = []

    for cand in candidates:
        name = resolved_names.get(cand.board.key)
        if not name or cand.board.key in unverified:
            continue
        tier = poll_tier_for(cand.board.ats, cand.us_tech)
        row_dict = {
            "company": name,
            "ats": cand.board.ats,
            "token/tenant+site": cand.token_raw,
            "source": SOURCE_TAG,
            "verified_ok": "true",
            "poll": tier,
        }
        line_out = _format_csv_row([row_dict.get(col, "") for col in out_fieldnames], newline)
        new_entries.append((_sort_key_for_row(row_dict), line_out))
        added_by_ats[cand.board.ats] += 1
        added_by_tier[tier or "workday"] += 1

    if new_entries and out_entries and not out_entries[-1][1].endswith(("\n", "\r")):
        last_key, last_line = out_entries[-1]
        out_entries[-1] = (last_key, last_line + newline)

    combined = out_entries + new_entries
    if was_sorted:
        combined.sort(key=lambda item: item[0])

    output_text = out_header + "".join(line for _, line in combined)
    output_bytes = (b"\xef\xbb\xbf" if has_bom else b"") + output_text.encode("utf-8")

    if not dry_run:
        _write_bytes_atomic(registry_path, output_bytes)

    return {
        "added": len(new_entries),
        "total": len(combined),
        "refreshed": refreshed,
        "reverified": len(reverified),
        "by_ats": dict(sorted(added_by_ats.items())),
        "by_tier": dict(sorted(added_by_tier.items())),
        "skips": dict(sorted(skips.items())),
        "dry_run": dry_run,
    }


def _print_summary(stats: dict) -> None:
    prefix = "[dry-run] " if stats["dry_run"] else ""
    print(f"{prefix}Added {stats['added']} boards ({stats['total']} total in registry)")
    if stats["by_ats"]:
        parts = ", ".join(f"{k}={v}" for k, v in stats["by_ats"].items())
        print(f"By platform: {parts}")
    if stats["by_tier"]:
        parts = ", ".join(f"{k}={v}" for k, v in stats["by_tier"].items())
        print(f"By tier: {parts}")
    if stats["reverified"]:
        print(f"Turned back on: {stats['reverified']}")
    if stats["refreshed"]:
        print(f"Refreshed tiers: {stats['refreshed']}")
    if stats["skips"]:
        parts = ", ".join(f"{k}={v}" for k, v in stats["skips"].items())
        print(f"Skipped: {parts}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export candidate boards into boards.csv")
    parser.add_argument("--db", type=Path, required=True, help="Path to read-only SQLite database")
    parser.add_argument("--registry", type=Path, default=Path("boards.csv"), help="Path to registry CSV")
    parser.add_argument("--limit", type=int, help="Maximum number of new candidate boards to process")
    parser.add_argument("--dry-run", action="store_true", help="Compute changes without writing the CSV")
    args = parser.parse_args(argv)
    try:
        stats = export_boards(args.db, args.registry, limit=args.limit, dry_run=args.dry_run)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"export_boards: {exc}", file=sys.stderr)
        return 1
    _print_summary(stats)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
