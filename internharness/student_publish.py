"""Build the student package and retain posting analysis for the next poll."""

import gzip
import json
import os
import time
import zlib
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from .agent.demand import (
    ALIASES, INDEX_VERSION, SHARED_VOCABULARY, VOCABULARIES, aggregate_index,
    analysis_fields, analyze_posting, posting_skills,
)
from .agent.local import json_bytes
from .site_feed import validate_site_feed, validate_site_skills
from .student_package import (
    DESCRIPTIONS, FEED, INDEX, MANIFEST, MAX_COMPRESSED, MAX_LINE, MAX_MANIFEST,
    PACKAGE_SCHEMA, RAW_LIMITS, check_size, valid_description,
)

MAX_ANALYSIS = 128 * 1024 * 1024

def digest(raw):
    return sha256(raw).hexdigest()


def load_analysis(path):
    if path is None:
        return None
    try:
        with gzip.open(path, "rb") as stream:
            checksum = stream.readline(66).rstrip(b"\n")
            raw = stream.read(MAX_ANALYSIS + 1)
        check_size("Inflated student analysis cache", len(raw), MAX_ANALYSIS)
        if checksum != digest(raw).encode("ascii"):
            raise ValueError("analysis cache checksum mismatch")
        cached = json.loads(raw)
        if not isinstance(cached, dict):
            raise ValueError("expected a posting analysis map")
        return cached
    except FileNotFoundError:
        return None
    except (OSError, ValueError, EOFError, RecursionError, zlib.error):
        print("Student analysis cache is unreadable. Recomputing.")
        return None


def replace_file(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def write_package(directory, feed, descriptions, index):
    # Apply the exact client limits before writing any package member.
    lines = []
    for record in descriptions.values():
        line = json_bytes(record)
        check_size(f"{DESCRIPTIONS} record", len(line), MAX_LINE)
        lines.append(line)
    files = {}
    for name, raw in (
        (FEED, json_bytes(feed)), (DESCRIPTIONS, b"".join(lines)),
        (INDEX, json_bytes({"schema_version": PACKAGE_SCHEMA, "index_version": INDEX_VERSION, **index})),
    ):
        check_size(f"{name} uncompressed", len(raw), RAW_LIMITS[name])
        body = gzip.compress(raw, compresslevel=6, mtime=0)
        check_size(name, len(body), MAX_COMPRESSED)
        files[name] = body
    manifest = json_bytes({
        "schema_version": PACKAGE_SCHEMA, "index_version": INDEX_VERSION,
        "digests": {name: digest(body) for name, body in files.items()},
    })
    check_size(MANIFEST, len(manifest), MAX_MANIFEST)
    for name, body in files.items():
        replace_file(directory / name, body)
    replace_file(directory / MANIFEST, manifest)


def cached_analysis(entry, key):
    if not isinstance(entry, list) or len(entry) != 2 or entry[0] != key:
        return None
    analysis = entry[1]
    if (not isinstance(analysis, dict)
            or analysis.get("state") not in ("analyzed", "missing", "non_english", "unreadable")
            or type(analysis.get("has_text")) is not bool
            or not isinstance(analysis.get("mentions"), list)):
        return None
    for field in ("requirements", "review", "restrictions"):
        rows = analysis.get(field)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            return None
    if any(type(row.get("alternative")) is not bool for row in analysis["requirements"]):
        return None
    try:
        validate_site_skills(posting_skills(analysis))
    except (KeyError, TypeError, ValueError):
        return None
    return analysis


def prepare_student_feed(full_feed, site_feed, descriptions, *, package_dir=None, analysis_cache=None,
                         cached_only=False, time_budget=None):
    """Fill site skills and optionally stage the package for the data branch commit.

    Return how many postings still need analysis. When the time budget runs out, the work so
    far goes to the cache for the next run, and no package is written.
    """
    deadline = None if time_budget is None else time.monotonic() + time_budget
    remaining = 0
    site_rows = {row["id"]: row for row in site_feed["postings"]}
    feed = {"meta": full_feed["meta"],
            "postings": [row for row in full_feed["postings"] if row["id"] in site_rows]}
    cached = load_analysis(analysis_cache)
    previous = cached if cached is not None else {}
    version = digest(json_bytes([INDEX_VERSION, SHARED_VOCABULARY, VOCABULARIES, ALIASES]))
    selected = {}
    updated = {}
    reused = 0
    dropped = 0
    for row in feed["postings"]:
        posting_id = row["id"]
        description = descriptions.get(posting_id)
        if description is not None:
            if valid_description(description, posting_id=posting_id) and len(json_bytes(description)) <= MAX_LINE:
                selected[posting_id] = description
            else:
                description = None
                dropped += 1
        text_digest = description["sha256"] if description is not None else None
        key = digest(json_bytes([version, analysis_fields(row), text_digest]))
        analysis = cached_analysis(previous.get(posting_id), key)
        if analysis is not None:
            reused += 1
        elif cached_only:
            site_rows[posting_id]["skills"] = None
            continue
        elif deadline is not None and time.monotonic() >= deadline:
            site_rows[posting_id]["skills"] = None
            remaining += 1
            continue
        else:
            analysis = analyze_posting(row, description)
        updated[posting_id] = [key, analysis]
        site_rows[posting_id]["skills"] = posting_skills(analysis)

    validate_site_feed(site_feed)
    if dropped:
        print(f"Student descriptions: dropped {dropped} invalid records.")
    if cached_only:
        print(f"Student analysis fallback: {reused} reused.")
        return 0
    if package_dir is not None and not remaining:
        index = aggregate_index((row, updated[row["id"]][1]) for row in feed["postings"])
        write_package(package_dir, feed, selected, index)
    if analysis_cache is not None and (
        cached is None or reused != len(updated) or updated.keys() != previous.keys()
    ):
        raw = json_bytes(updated)
        check_size("Inflated student analysis cache", len(raw), MAX_ANALYSIS)
        body = gzip.compress(digest(raw).encode("ascii") + b"\n" + raw, compresslevel=6, mtime=0)
        replace_file(analysis_cache, body)
    print(f"Student analysis: {len(updated) - reused} analyzed, {reused} reused.")
    if remaining:
        print(f"Student analysis: {remaining} postings left for the next run.")
    return remaining
