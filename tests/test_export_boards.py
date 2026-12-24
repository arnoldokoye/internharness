"""Tests for tools/export_boards.py."""

from __future__ import annotations

import csv
import hashlib
import os
import sqlite3
import stat
from pathlib import Path

import httpx
import pytest

from tools import export_boards as exp


def _make_db(path: Path, rows: list[tuple]) -> Path:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            """
            CREATE TABLE boards (
                key TEXT,
                ats TEXT,
                token TEXT,
                company TEXT,
                ok INTEGER,
                jobs INTEGER,
                us_tech INTEGER,
                us_tech_interns INTEGER
            )
            """
        )
        conn.executemany(
            "INSERT INTO boards VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.commit()
    finally:
        conn.close()
    return path


def test_export_replaces_guessed_names_filters_bad_and_sets_tiers(tmp_path):
    registry = tmp_path / "boards.csv"
    registry.write_bytes(
        b"company,ats,token/tenant+site,source,verified_ok\r\n"
        b"ExistingGH,greenhouse,existing,curated,true\r\n"
        b"ExistingWD,workday,acme/wd5/old_site,boards_full,true\r\n"
    )

    db_path = _make_db(
        tmp_path / "secret_universe.sqlite",
        [
            # Already in registry by Board.key
            ("greenhouse:existing", "greenhouse", "existing", "ExistingGH", 1, 10, 5, 1),
            # Guessed name replaced by Greenhouse API
            ("greenhouse:stripe", "greenhouse", "stripe", "guessed_stripe", 1, 50, 12, 3),
            # Ashby HTML title with HTML entities + trailing " Jobs", us_tech=0 -> rotate
            ("ashby:onepass", "ashby", "onepass", "", 1, 5, 0, 0),
            # Ashby generic page title -> skipped
            ("ashby:generic1", "ashby", "generic1", "SomeCo", 1, 3, 1, 0),
            # Lever HTML title
            ("lever:palantir", "lever", "palantir", "guessed_palantir", 1, 20, 4, 1),
            # SmartRecruiters with postings -> kept
            ("smartrecruiters:sr_good", "smartrecruiters", "sr_good", "", 1, 8, 2, 0),
            # SmartRecruiters with 200 but empty content -> skipped
            ("smartrecruiters:sr_empty", "smartrecruiters", "sr_empty", "EmptySR", 1, 8, 2, 0),
            # Workable with us_tech > 0 -> still rotate
            ("workable:workco", "workable", "workco", "guessed_workco", 1, 15, 7, 1),
            # Workday tenant already listed (different site) -> skipped
            ("workday:acme/wd1/new_site", "workday", "acme/wd1/new_site", "Acme", 1, 99, 50, 10),
            # New Workday tenant with two sites: pick highest us_tech, then jobs
            ("workday:newwd/wd5/site_a", "workday", "newwd/wd5/site_a", "New WD Co", 1, 100, 2, 0),
            ("workday:newwd/wd5/site_b", "workday", "newwd/wd5/site_b", "New WD Co", 1, 30, 5, 1),
            # Workday with blank company -> skipped
            ("workday:blankwd/wd5/careers", "workday", "blankwd/wd5/careers", "   ", 1, 10, 2, 0),
            # Not ok or 0 jobs -> ignored
            ("greenhouse:dead", "greenhouse", "dead", "DeadCo", 0, 10, 5, 0),
            ("greenhouse:zero", "greenhouse", "zero", "ZeroCo", 1, 0, 0, 0),
            # Test boards (token or fetched name) -> skipped
            ("greenhouse:acme-sandbox", "greenhouse", "acme-sandbox", "Acme", 1, 10, 5, 0),
            ("greenhouse:clean_tok", "greenhouse", "clean_tok", "Clean", 1, 10, 5, 0),
            # Non-test word containing "test" as substring -> kept
            ("greenhouse:latestco", "greenhouse", "latestco", "guessed", 1, 4, 1, 0),
        ],
    )

    # Make DB read-only and record its hash to prove it is never written.
    os.chmod(db_path, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    db_sha_before = hashlib.sha256(db_path.read_bytes()).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://boards-api.greenhouse.io/v1/boards/stripe":
            return httpx.Response(200, json={"name": "Stripe"})
        if url == "https://boards-api.greenhouse.io/v1/boards/clean_tok":
            return httpx.Response(200, json={"name": "Acme Demo"})
        if url == "https://boards-api.greenhouse.io/v1/boards/latestco":
            return httpx.Response(200, json={"name": "Latest Systems"})
        if url == "https://jobs.ashbyhq.com/onepass":
            return httpx.Response(200, text="<html><head><title> 1Password &amp; Co.   Jobs </title></head></html>")
        if url == "https://jobs.ashbyhq.com/generic1":
            return httpx.Response(200, text="<html><head><title>Page not found</title></head></html>")
        if url == "https://jobs.lever.co/palantir":
            return httpx.Response(200, text="<html><head><title>Palantir Technologies</title></head></html>")
        if url == "https://api.smartrecruiters.com/v1/companies/sr_good/postings?limit=1":
            return httpx.Response(200, json={"content": [{"company": {"name": "SR Good Inc"}}]})
        if url == "https://api.smartrecruiters.com/v1/companies/sr_empty/postings?limit=1":
            return httpx.Response(200, json={"content": []})
        if url == "https://apply.workable.com/api/v1/widget/accounts/workco":
            return httpx.Response(200, json={"name": "Workable Co"})
        raise AssertionError(f"unexpected URL: {url}")

    transport = httpx.MockTransport(handler)
    stats = exp.export_boards(db_path, registry, transport=transport, workable_spacing=0.0)

    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == db_sha_before
    assert stats["added"] == 7
    assert stats["skips"]["already_in_registry"] == 1
    assert stats["skips"]["generic_name"] == 1
    assert stats["skips"]["no_postings"] == 1
    assert stats["skips"]["workday_tenant_exists"] == 1
    assert stats["skips"]["workday_duplicate_tenant"] == 1
    assert stats["skips"]["empty_name"] == 1
    assert stats["skips"]["test_board"] == 2

    rows = list(csv.DictReader(registry.read_text(encoding="utf-8").splitlines()))
    by_key = {(r["ats"], r["token/tenant+site"]): r for r in rows}

    # Existing rows preserved with empty poll column and untouched source.
    assert by_key[("greenhouse", "existing")]["company"] == "ExistingGH"
    assert by_key[("greenhouse", "existing")]["source"] == "curated"
    assert by_key[("greenhouse", "existing")]["poll"] == ""
    assert by_key[("workday", "acme/wd5/old_site")]["source"] == "boards_full"
    assert ("workday", "acme/wd1/new_site") not in by_key

    # New rows have canonical names, source=board_universe, verified_ok=true, and right poll tier.
    assert by_key[("greenhouse", "stripe")] == {
        "company": "Stripe", "ats": "greenhouse", "token/tenant+site": "stripe",
        "source": "board_universe", "verified_ok": "true", "poll": "every",
    }
    assert by_key[("greenhouse", "latestco")]["company"] == "Latest Systems"
    assert by_key[("ashby", "onepass")]["company"] == "1Password & Co."
    assert by_key[("ashby", "onepass")]["poll"] == "rotate"
    assert by_key[("lever", "palantir")]["company"] == "Palantir Technologies"
    assert by_key[("lever", "palantir")]["poll"] == "every"
    assert by_key[("smartrecruiters", "sr_good")]["company"] == "SR Good Inc"
    assert by_key[("smartrecruiters", "sr_good")]["poll"] == "every"
    assert by_key[("workable", "workco")]["company"] == "Workable Co"
    assert by_key[("workable", "workco")]["poll"] == "rotate"
    assert by_key[("workday", "newwd/wd5/site_b")]["company"] == "New WD Co"
    assert by_key[("workday", "newwd/wd5/site_b")]["poll"] == ""
    assert ("workday", "newwd/wd5/site_a") not in by_key

    # File remained sorted because the input was sorted, and kept CRLF.
    first_bytes = registry.read_bytes()
    assert b"\r\n" in first_bytes
    sort_keys = [(r["ats"].lower(), r["token/tenant+site"].lower()) for r in rows]
    assert sort_keys == sorted(sort_keys)

    # Idempotent second run produces byte-for-byte identical file and never re-fetches added boards.
    second_run_urls: list[str] = []

    def second_handler(request: httpx.Request) -> httpx.Response:
        second_run_urls.append(str(request.url))
        return handler(request)

    stats2 = exp.export_boards(
        db_path, registry, transport=httpx.MockTransport(second_handler), workable_spacing=0.0
    )
    assert stats2["added"] == 0
    assert stats2["refreshed"] == 0
    assert not any(tok in url for url in second_run_urls for tok in ("stripe", "onepass", "palantir", "sr_good", "workco", "latestco"))
    assert registry.read_bytes() == first_bytes


def test_export_tier_refresh_only_touches_board_universe_and_preserves_unsorted(tmp_path):
    # Intentionally unsorted CSV with a curated row and a board_universe row.
    registry = tmp_path / "boards.csv"
    registry.write_bytes(
        b"company,ats,token/tenant+site,source,verified_ok,poll\n"
        b'"Zeta, Inc.",lever,zeta,curated,true,every\n'
        b"AlphaCo,ashby,alpha,board_universe,true,rotate\n"
        b"KeepMe,greenhouse,removed_from_db,board_universe,true,every\n"
    )

    db_path = _make_db(
        tmp_path / "db.sqlite",
        [
            # Curated row has us_tech=0 in DB, must NOT be touched.
            ("lever:zeta", "lever", "zeta", "Zeta", 1, 5, 0, 0),
            # board_universe row gained us_tech=3 -> should refresh rotate -> every.
            ("ashby:alpha", "ashby", "alpha", "AlphaCo", 1, 10, 3, 1),
            # New board appended at the end (since CSV is unsorted).
            ("ashby:beta", "ashby", "beta", "", 1, 4, 0, 0),
        ],
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://jobs.ashbyhq.com/beta":
            return httpx.Response(200, text="<title>Beta Labs Jobs</title>")
        raise AssertionError(f"unexpected URL: {request.url}")

    stats = exp.export_boards(db_path, registry, transport=httpx.MockTransport(handler), workable_spacing=0.0)
    assert stats["added"] == 1
    assert stats["refreshed"] == 1

    lines = registry.read_text(encoding="utf-8").splitlines()
    # Exact bytes of curated row and removed_from_db row preserved, order preserved, new row appended.
    assert lines[1] == '"Zeta, Inc.",lever,zeta,curated,true,every'
    assert lines[2] == "AlphaCo,ashby,alpha,board_universe,true,every"
    assert lines[3] == "KeepMe,greenhouse,removed_from_db,board_universe,true,every"
    assert lines[4] == "Beta Labs,ashby,beta,board_universe,true,rotate"


def test_export_429_retries_and_dry_run_and_no_db_path_in_output(tmp_path, capsys, monkeypatch):
    registry = tmp_path / "boards.csv"
    original = b"company,ats,token/tenant+site,source,verified_ok\n"
    registry.write_bytes(original)

    db_path = _make_db(
        tmp_path / "very_private_db_name.sqlite",
        [
            ("greenhouse:retryco", "greenhouse", "retryco", "", 1, 5, 2, 1),
        ],
    )

    attempts = 0
    sleeps: list[float] = []
    now_t = 0.0

    async def fake_sleep(seconds: float) -> None:
        nonlocal now_t
        sleeps.append(seconds)
        now_t += seconds

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "120"})  # clamped to 60
        if attempts == 2:
            return httpx.Response(429, headers={"Retry-After": "5"})
        return httpx.Response(200, json={"name": "Retry Corp"})

    stats = exp.export_boards(
        db_path,
        registry,
        dry_run=True,
        transport=httpx.MockTransport(handler),
        workable_spacing=0.0,
        sleep=fake_sleep,
        clock=lambda: now_t,
    )
    assert attempts == 3
    assert sleeps == [60.0, 5.0]
    assert stats["added"] == 1
    # dry-run never modifies registry.
    assert registry.read_bytes() == original

    # Summary output never prints the database path or internal DB columns.
    exp._print_summary(stats)
    out = capsys.readouterr().out
    assert "very_private_db_name" not in out
    assert "us_tech" not in out
    assert "greenhouse=1" in out
    assert "every=1" in out


@pytest.mark.parametrize("name,token,expected", [
    ("", "leverdemo-8", True), ("Parkdepot", "salesdemo-jr", True), ("", "agodasandbox", True),
    ("Arevon", "arevonenergyimpltest", True), ("UiPath", "demo.uipath.com", True), ("Acme Demo", "acme", True),
    ("Sandbox VR", "sandboxvr", False), ("SandboxAQ", "sandboxaq", False), ("TestGorilla", "testgorilla", False),
    ("Blueprint Test Prep", "blueprinttestprep", False), ("Demostack", "demostack", False),
])
def test_test_boards_are_told_apart_from_real_companies(name, token, expected):
    assert exp.is_test_board(name, token) is expected


def test_duplicate_and_repost_boards_are_not_exported(tmp_path):
    registry = tmp_path / "boards.csv"
    registry.write_text("company,ats,token/tenant+site,source,verified_ok\nA,lever,a,curated,true\n")
    db = _make_db(tmp_path / "u.sqlite", [("k", "greenhouse", "c3iot", "C3 AI", 1, 60, 20, 3)])
    stats = exp.export_boards(db, registry, transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"name": "C3 AI"})))
    assert stats["added"] == 0
    assert stats["skips"] == {"duplicate_or_repost_board": 1}


def test_unverified_row_that_works_now_is_turned_back_on_once(tmp_path):
    registry = tmp_path / "boards.csv"
    registry.write_text(
        "company,ats,token/tenant+site,source,verified_ok\n"
        "Neuralink,greenhouse,neuralink,harvested,false\nDead Co,greenhouse,deadco,harvested,false\n"
    )
    db = _make_db(tmp_path / "u.sqlite", [
        ("a", "greenhouse", "neuralink", "", 1, 60, 20, 7), ("b", "greenhouse", "deadco", "", 0, 0, 0, 0),
    ])
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"name": "Neuralink"}))
    stats = exp.export_boards(db, registry, transport=transport)
    assert (stats["added"], stats["reverified"]) == (0, 1)
    first = registry.read_bytes()
    assert first.decode().splitlines()[1:] == [
        "Neuralink,greenhouse,neuralink,harvested|board_universe,true,every",
        "Dead Co,greenhouse,deadco,harvested,false,",
    ]
    assert exp.export_boards(db, registry, transport=transport)["reverified"] == 0
    assert registry.read_bytes() == first


def test_export_boards_leaves_extra_site_rows_untouched(tmp_path):
    registry = tmp_path / "boards.csv"
    original = (
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "KLA,workday,kla/wd1/Search,curated,true,\n"
        "KLA,workday,kla/wd1/UR,extra_site,true,\n"
        "Salesforce,workday,salesforce/wd12/External_Career_Site,curated,true,\n"
        "Salesforce,workday,salesforce/wd12/Futureforce_Internships,extra_site|board_universe,true,\n"
    )
    registry.write_text(original, encoding="utf-8")
    db = _make_db(tmp_path / "u.sqlite", [
        ("1", "workday", "kla/wd1/UR", "KLA Corp", 1, 20, 10, 5),
        ("2", "workday", "kla/wd1/AnotherSite", "KLA Corp", 1, 50, 20, 10),
        ("3", "workday", "salesforce/wd12/Futureforce_Internships", "Salesforce", 1, 40, 15, 10),
        ("4", "workday", "newco/wd5/Careers", "NewCo", 1, 30, 10, 5),
    ])
    stats = exp.export_boards(db, registry, transport=httpx.MockTransport(lambda r: httpx.Response(404)))
    assert stats["added"] == 1
    assert stats["refreshed"] == 0
    assert stats["reverified"] == 0
    lines = registry.read_text(encoding="utf-8").splitlines()
    assert "KLA,workday,kla/wd1/UR,extra_site,true," in lines
    assert "Salesforce,workday,salesforce/wd12/Futureforce_Internships,extra_site|board_universe,true," in lines
    assert "NewCo,workday,newco/wd5/Careers,board_universe,true," in lines
    assert not any("AnotherSite" in line for line in lines)
