"""Shared wire format and limits for the pinned student snapshot."""

import gzip
import io
import re
from datetime import datetime
from hashlib import sha256

PACKAGE_SCHEMA = 1
PACKAGE_DIR = "student"
MANIFEST = "manifest.json"
FEED = "feed.json.gz"
DESCRIPTIONS = "descriptions.jsonl.gz"
INDEX = "index.json.gz"
MAX_MANIFEST = 64 * 1024
MAX_COMPRESSED = 32 * 1024 * 1024
MAX_LINE = 128 * 1024
RAW_LIMITS = {
    FEED: 64 * 1024 * 1024,
    DESCRIPTIONS: 256 * 1024 * 1024,
    INDEX: 128 * 1024 * 1024,
}
DIGEST = re.compile(r"[0-9a-f]{64}")


class PackageTooLarge(ValueError):
    pass


def check_size(name, size, limit):
    if size > limit:
        raise PackageTooLarge(f"{name} is {size:,} bytes and exceeds the {limit:,}-byte student limit.")


def inflate(name, body):
    with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
        raw = stream.read(RAW_LIMITS[name] + 1)
    check_size(name, len(raw), RAW_LIMITS[name])
    return raw


def valid_description(row, *, posting_id=None):
    if (not isinstance(row, dict) or row.keys() != {"id", "sha256", "fetched_at", "text"}
            or any(not isinstance(value, str) for value in row.values())
            or not row["id"].strip() or (posting_id is not None and row["id"] != posting_id)):
        return False
    try:
        row["id"].encode("utf-8")
        return (datetime.fromisoformat(row["fetched_at"]).utcoffset() is not None
                and sha256(row["text"].encode("utf-8")).hexdigest() == row["sha256"])
    except ValueError:
        return False


def package_digests(manifest):
    if (type(manifest.get("schema_version")) is not int
            or manifest["schema_version"] != PACKAGE_SCHEMA
            or type(manifest.get("index_version")) is not int
            or manifest["index_version"] < 1):
        raise ValueError("Unsupported student package manifest.")
    digests = manifest.get("digests")
    if (not isinstance(digests, dict) or digests.keys() != RAW_LIMITS.keys()
            or any(not isinstance(value, str) or not DIGEST.fullmatch(value) for value in digests.values())):
        raise ValueError("Invalid student package digests.")
    return digests
