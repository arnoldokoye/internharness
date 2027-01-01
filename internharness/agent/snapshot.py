"""Sync and read immutable snapshots of the public feed and description cache."""

from __future__ import annotations

import gzip
import io
import json
import os
import re
import time
import zlib
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from uuid import uuid4
from weakref import finalize

import httpx

from ..feed import validate_feed
from .. import student_package as package
from .demand import FAMILIES, INDEX_VERSION, build_index
from .local import (
    fcntl, json_bytes, open_absolute_directory, open_directory, read_regular, replace_regular,
    writer_lock,
)

REF_URL = "https://api.github.com/repos/arnoldokoye/internharness/git/ref/heads/data"
RAW = "https://raw.githubusercontent.com/arnoldokoye/internharness"
FEED_FILE = "v1.json"
DESCRIPTIONS_FILE = "descriptions.jsonl.gz"
INDEX_FILE = "index.json"
_INDEX_CACHE: dict[tuple[str, str | None], dict] = {}
SHA = re.compile(r"[0-9a-f]{40}")
GENERATION = re.compile(r"[0-9a-f]{40}(?:\.feed-only)?(?:\.repair-[0-9a-f]{32})?")
STAGING = re.compile(r"\.incoming-[0-9a-f]{32}")
GENERATION_FILES = {FEED_FILE, INDEX_FILE, DESCRIPTIONS_FILE, "manifest.json"}
STAGING_FILE = re.compile(rf"\.(?:{'|'.join(map(re.escape, sorted(GENERATION_FILES)))})\.[0-9a-f]{{32}}")
RETAINED_GENERATIONS = 2
DIGEST = re.compile(r"[0-9a-f]{64}")
ETAG = re.compile(r'(?:W/)?"[0-9a-f]{32,128}"')
CACHE_TTL = timedelta(minutes=10)
STALE_AFTER = timedelta(hours=24)
MAX_REF = package.MAX_MANIFEST
MAX_FEED = package.RAW_LIMITS[package.FEED]
MAX_GZIP = package.MAX_COMPRESSED
MAX_INFLATED = package.RAW_LIMITS[package.DESCRIPTIONS]
MAX_INDEX = package.RAW_LIMITS[package.INDEX]
MAX_LINE = package.MAX_LINE
STALL_SECONDS = 30
TOTAL_SECONDS = 600


class DownloadError(ValueError):
    """A safe, actionable message for a public snapshot download."""


class CacheError(ValueError):
    def __init__(self):
        super().__init__("CACHE_REPAIR_REQUIRED: Run ih sync to repair the public cache.")


def utcnow():
    return datetime.now(timezone.utc)


def parse_time(value):
    timestamp = datetime.fromisoformat(value)
    if timestamp.utcoffset() is None:
        raise ValueError("Expected a timezone-aware timestamp.")
    return timestamp


def read_feed(raw: bytes) -> dict:
    feed = json.loads(raw)
    validate_feed(feed)
    ids = [row["id"] for row in feed["postings"]]
    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate posting ID in the public feed.")
    return feed


def read_descriptions(raw: bytes, open_ids: set[str]) -> dict:
    descriptions, _ = _read_descriptions(raw, open_ids)
    return descriptions


def _read_descriptions(raw, open_ids):
    if not raw:
        raise ValueError("Description cache has no gzip member.")
    descriptions = {}
    seen = set()
    size = 0
    dropped = 0
    oversized = False
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        while line := stream.readline(MAX_LINE + 1):
            size += len(line)
            package.check_size("Inflated description cache", size, MAX_INFLATED)
            if oversized or len(line) > MAX_LINE:
                dropped += not oversized
                oversized = not line.endswith(b"\n")
                continue
            try:
                row = json.loads(line)
            except (ValueError, RecursionError):
                dropped += 1
                continue
            if not package.valid_description(row):
                dropped += 1
                continue
            if row["id"] in seen:
                dropped += 1
                continue
            seen.add(row["id"])
            if row["id"] in open_ids:
                descriptions[row["id"]] = row
    return descriptions, dropped


@dataclass(frozen=True)
class Snapshot:
    directory: Path
    sha: str
    as_of: str
    checked_at: str
    descriptions_available: bool
    etag: str | None
    feed_digest: str
    index_digest: str
    descriptions_digest: str | None
    student_index_version: int | None = None

    @property
    def stale(self) -> bool:
        return utcnow() - parse_time(self.as_of) >= STALE_AFTER

    @property
    def age_seconds(self) -> int:
        return max(0, int((utcnow() - parse_time(self.as_of)).total_seconds()))

    def description(self, posting_id: str) -> str | None:
        return next((text for _, text in self.descriptions({posting_id})), None)

    def descriptions(self, posting_ids):
        """Read selected posting descriptions in a single verified archive pass."""
        if not self.descriptions_available:
            return
        remaining = set(posting_ids)
        if not remaining:
            return
        raw = self._read(DESCRIPTIONS_FILE, self.descriptions_digest, limit=MAX_GZIP)
        # The archive matches the bytes whose records and digests sync validated.
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            for line in stream:
                row = json.loads(line)
                posting_id = row["id"]
                if posting_id in remaining:
                    remaining.remove(posting_id)
                    if row["text"]:
                        yield posting_id, row["text"]
                    if not remaining:
                        break

    def index(self) -> dict:
        data = json.loads(self._read(INDEX_FILE, self.index_digest, limit=MAX_INDEX))
        if data.get("index_version") == INDEX_VERSION:
            return data
        key = (self.feed_digest, self.descriptions_digest)
        cached = _INDEX_CACHE.get(key)
        if cached is not None:
            return cached
        feed = self.feed()
        descriptions = {}
        if self.descriptions_available:
            descriptions_raw = self._read(DESCRIPTIONS_FILE, self.descriptions_digest, limit=MAX_GZIP)
            descriptions = read_descriptions(descriptions_raw, {row["id"] for row in feed["postings"]})
        rebuilt = {"schema_version": 1, "index_version": INDEX_VERSION, **build_index(feed, descriptions)}
        if len(_INDEX_CACHE) >= 8:
            _INDEX_CACHE.clear()
        _INDEX_CACHE[key] = rebuilt
        return rebuilt

    def feed(self) -> dict:
        return json.loads(self._read(FEED_FILE, self.feed_digest, limit=MAX_FEED))

    def _read(self, name, digest, *, limit=None):
        try:
            with open_absolute_directory(self.directory) as directory:
                return _verified_file(directory, name, digest, limit=limit)
        except (OSError, ValueError):
            raise CacheError() from None


def _verified_file(directory, name, digest, *, limit=None):
    raw = read_regular(directory, name, limit=limit)
    if sha256(raw).hexdigest() != digest:
        raise CacheError()
    return raw


@contextmanager
def _open_cache(root, *, create=False):
    with open_absolute_directory(root, create=create) as workspace:
        with open_directory(workspace, ("public-cache",), create=create) as cache:
            yield cache


def _load_active(cache_path, cache, *, verify=False):
    try:
        pointer_raw = read_regular(cache, "current.json", limit=MAX_REF)
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        raise CacheError() from None
    try:
        pointer = json.loads(pointer_raw)
        sha = pointer["sha"]
        complete = pointer["descriptions_available"]
        if pointer["schema_version"] != 1 or not SHA.fullmatch(sha) or type(complete) is not bool:
            raise CacheError()
        base = sha if complete else f"{sha}.feed-only"
        generation = pointer.get("generation", base)
        if not re.fullmatch(rf"{re.escape(base)}(?:\.repair-[0-9a-f]{{32}})?", generation):
            raise CacheError()
        with open_directory(cache, (generation,)) as directory:
            fcntl.flock(directory, fcntl.LOCK_SH)
            manifest = json.loads(read_regular(directory, "manifest.json", limit=MAX_REF))
            if (
                manifest["schema_version"] != 1 or manifest["sha"] != sha
                or manifest["descriptions_available"] is not complete
            ):
                raise CacheError()
            digests = manifest["digests"]
            feed_digest, index_digest = digests[FEED_FILE], digests[INDEX_FILE]
            descriptions_digest = digests.get(DESCRIPTIONS_FILE)
            if (
                not DIGEST.fullmatch(feed_digest) or not DIGEST.fullmatch(index_digest)
                or (complete and not DIGEST.fullmatch(descriptions_digest))
                or (not complete and descriptions_digest is not None)
            ):
                raise CacheError()
            if verify:
                _verified_file(directory, FEED_FILE, feed_digest, limit=MAX_FEED)
                _verified_file(directory, INDEX_FILE, index_digest, limit=MAX_INDEX)
                if complete:
                    _verified_file(directory, DESCRIPTIONS_FILE, descriptions_digest, limit=MAX_GZIP)
            as_of = manifest["as_of"]
            checked_at = pointer["checked_at"]
            parse_time(as_of)
            parse_time(checked_at)
            etag = pointer["etag"]
            result = Snapshot(
                cache_path / generation, sha, as_of, checked_at, complete,
                etag if isinstance(etag, str) and ETAG.fullmatch(etag) else None,
                feed_digest, index_digest, descriptions_digest, manifest.get("student_index_version"),
            )
            # Keep the generation pinned for every read made through this snapshot.
            finalize(result, os.close, os.dup(directory))
            return result
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        raise CacheError() from None


def active_snapshot(root: Path, *, verify=False) -> Snapshot | None:
    try:
        root = root.resolve()
        with _open_cache(root) as cache:
            # Prevent pruning between reading the pointer and pinning its generation.
            fcntl.flock(cache, fcntl.LOCK_SH)
            return _load_active(root / "public-cache", cache, verify=verify)
    except FileNotFoundError:
        return None
    except (OSError, RuntimeError):
        raise CacheError() from None


def _get(client, url, limit, *, etag=None, expected=()):
    headers = {"If-None-Match": etag} if etag else {}
    deadline = time.monotonic() + TOTAL_SECONDS
    for attempt in range(2):
        with client.stream("GET", url, headers=headers) as response:
            if response.status_code in expected:
                return None, response.headers.get("ETag")
            limited = response.status_code == 429 or (
                response.status_code == 403
                and (response.headers.get("X-RateLimit-Remaining") == "0"
                     or "Retry-After" in response.headers)
            )
            if not limited:
                response.raise_for_status()
                if response.status_code != 200:
                    raise ValueError("Unexpected status from public feed host.")
                if response.headers.get("Content-Encoding", "identity") != "identity":
                    raise ValueError("Unexpected encoding from public feed host.")
                content_length = response.headers.get("Content-Length")
                if content_length is not None:
                    package.check_size("Public download", int(content_length), limit)
                data = bytearray()
                for chunk in response.iter_bytes():
                    if time.monotonic() > deadline:
                        raise httpx.ReadTimeout("Public download exceeded its total time limit.")
                    package.check_size("Public download", len(data) + len(chunk), limit)
                    data.extend(chunk)
                if time.monotonic() > deadline:
                    raise httpx.ReadTimeout("Public download exceeded its total time limit.")
                return bytes(data), response.headers.get("ETag")
            delay = response.headers.get("Retry-After", "")
            if response.headers.get("X-RateLimit-Remaining") == "0":
                try:
                    reset = datetime.fromtimestamp(int(response.headers["X-RateLimit-Reset"]), timezone.utc)
                except (KeyError, ValueError, OverflowError, OSError):
                    pass
                else:
                    raise DownloadError(
                        f"GitHub rate-limited the download. Run ih sync again after {reset:%Y-%m-%d %H:%M:%S UTC}."
                    )
                if not delay:
                    raise DownloadError("GitHub rate-limited the download. Wait and run ih sync again later.")
            if attempt or delay and delay not in {"0", "1", "2"}:
                raise DownloadError("GitHub rate-limited the download. Wait and run ih sync again later.")
        time.sleep(max(1, int(delay)) if delay else 1)


def _write_pointer(cache, generation, sha, complete, checked_at, etag):
    replace_regular(cache, "current.json", json_bytes({
        "schema_version": 1, "generation": generation, "sha": sha, "descriptions_available": complete,
        "checked_at": checked_at, "etag": etag,
    }))


def _publish(cache, sha, feed_raw, descriptions_raw, feed, index_raw):
    complete = descriptions_raw is not None
    generation = sha if complete else f"{sha}.feed-only"
    try:
        os.stat(generation, dir_fd=cache, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        generation = f"{generation}.repair-{uuid4().hex}"
    files = {
        FEED_FILE: feed_raw,
        INDEX_FILE: index_raw,
    }
    if complete:
        files[DESCRIPTIONS_FILE] = descriptions_raw
    files["manifest.json"] = json_bytes({
        "schema_version": 1, "sha": sha, "descriptions_available": complete,
        "as_of": feed["meta"]["generated_at"], "student_index_version": INDEX_VERSION,
        "digests": {name: sha256(raw).hexdigest() for name, raw in files.items()},
    })
    temporary = f".incoming-{uuid4().hex}"
    os.mkdir(temporary, mode=0o700, dir_fd=cache)
    with open_directory(cache, (temporary,)) as stage:
        try:
            for name, raw in files.items():
                replace_regular(stage, name, raw)
            os.rename(temporary, generation, src_dir_fd=cache, dst_dir_fd=cache)
        except BaseException:
            for name in files:
                try:
                    os.unlink(name, dir_fd=stage)
                except FileNotFoundError:
                    pass
            os.rmdir(temporary, dir_fd=cache)
            raise
    return generation


def _remove_generation(cache, generation):
    try:
        with open_directory(cache, (generation,)) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            names = os.listdir(directory)
            if any(name not in GENERATION_FILES and not STAGING_FILE.fullmatch(name) for name in names):
                return
            for name in names:
                os.unlink(name, dir_fd=directory)
            os.rmdir(generation, dir_fd=cache)
    except OSError:
        # Live readers and filesystem errors can defer cleanup to the next sync.
        pass


def _prune_generations(cache, current):
    """Keep the active generation, one recent fallback, and any generations in use."""
    fcntl.flock(cache, fcntl.LOCK_EX)
    try:
        with os.scandir(cache) as entries:
            generations = [
                (entry.stat(follow_symlinks=False).st_mtime_ns, entry.name)
                for entry in entries
                if entry.name != current and GENERATION.fullmatch(entry.name)
                and entry.is_dir(follow_symlinks=False)
            ]
        generations.sort(reverse=True)
        for _, generation in generations[RETAINED_GENERATIONS - 1:]:
            _remove_generation(cache, generation)
        for name in os.listdir(cache):
            if STAGING.fullmatch(name):
                _remove_generation(cache, name)
    except OSError:
        # The current pointer is already valid. Retry housekeeping on the next sync.
        pass
    finally:
        fcntl.flock(cache, fcntl.LOCK_UN)


def _download_package(client, sha, *, on_rebuild):
    base = f"{RAW}/{sha}/{package.PACKAGE_DIR}"
    try:
        manifest_raw, _ = _get(client, f"{base}/{package.MANIFEST}", MAX_REF)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in {404, 410}:
            raise DownloadError("The student download is being prepared. Try again in 15 minutes.") from None
        raise

    manifest = json.loads(manifest_raw)
    digests = package.package_digests(manifest)
    members = {}
    for name, digest in digests.items():
        raw, _ = _get(client, f"{base}/{name}", MAX_GZIP)
        if sha256(raw).hexdigest() != digest:
            raise ValueError("Student package digest mismatch.")
        members[name] = raw

    feed_raw = package.inflate(package.FEED, members[package.FEED])
    feed = read_feed(feed_raw)
    descriptions_raw = members[package.DESCRIPTIONS]
    open_ids = {row["id"] for row in feed["postings"]}
    rebuild = manifest["index_version"] != INDEX_VERSION
    descriptions, dropped = _read_descriptions(descriptions_raw, open_ids)
    index_raw = package.inflate(package.INDEX, members[package.INDEX])
    if dropped:
        if on_rebuild is not None:
            on_rebuild(f"Dropped {dropped} invalid student description records. Rebuilding the index.")
        descriptions_raw = gzip.compress(b"".join(json_bytes(row) for row in descriptions.values()), mtime=0)
        package.check_size("Filtered description cache", len(descriptions_raw), MAX_GZIP)
    if rebuild or dropped:
        if rebuild and not dropped and on_rebuild is not None:
            on_rebuild("The student package uses a different index version. Rebuilding from the downloaded descriptions.")
        index_raw = json_bytes({
            "schema_version": package.PACKAGE_SCHEMA, "index_version": INDEX_VERSION,
            **build_index(feed, descriptions),
        })
        package.check_size("Rebuilt index", len(index_raw), MAX_INDEX)
    else:
        _validate_index(json.loads(index_raw), open_ids)
    return feed_raw, descriptions_raw, feed, index_raw


def _validate_index(index, open_ids):
    if (type(index["schema_version"]) is not int or index["schema_version"] != package.PACKAGE_SCHEMA
            or type(index["index_version"]) is not int or index["index_version"] != INDEX_VERSION):
        raise ValueError("Unexpected student index version.")
    families = index["families"]
    if set(families) != set(FAMILIES):
        raise ValueError("Invalid student index families.")
    for family, summary in families.items():
        coverage = summary["coverage"]
        if (summary["family"] != family or not isinstance(summary["skills"], list)
                or type(coverage) not in (int, float) or not 0 <= coverage <= 1
                or type(summary["active"]) is not int or type(summary["analyzed"]) is not int
                or not 0 <= summary["analyzed"] <= summary["active"]):
            raise ValueError("Invalid student index summary.")
    for key in ("requirements", "review", "mentions", "restrictions"):
        rows = index[key]
        if not isinstance(rows, dict) or not rows.keys() <= open_ids:
            raise ValueError("Invalid student index posting IDs.")
        if any(not isinstance(entries, list) for entries in rows.values()):
            raise ValueError("Invalid student index evidence.")
    available = index["restriction_text_available"]
    if not isinstance(available, list) or not set(available) <= open_ids:
        raise ValueError("Invalid student index description IDs.")


def _refresh(cache_path, cache, client, previous, *, on_rebuild):
    reusable = previous is not None and previous.student_index_version == INDEX_VERSION
    etag = previous.etag if reusable else None
    try:
        ref_raw, new_etag = _get(client, REF_URL, MAX_REF, etag=etag, expected=(304,) if etag else ())
        checked_at = utcnow().isoformat()
        if ref_raw is None:
            _write_pointer(cache, previous.directory.name, previous.sha, True, checked_at, new_etag or etag)
            return _load_active(cache_path, cache)

        ref = json.loads(ref_raw)
        target = ref.get("object") if isinstance(ref, dict) else None
        if (
            not isinstance(target, dict) or ref.get("ref") != "refs/heads/data"
            or target.get("type") != "commit"
        ):
            raise ValueError("Public data ref did not identify a commit.")
        sha = target.get("sha")
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ValueError("Invalid public data commit SHA.")
        if reusable and sha == previous.sha:
            _write_pointer(cache, previous.directory.name, sha, True, checked_at, new_etag)
            return _load_active(cache_path, cache)

        files = _download_package(client, sha, on_rebuild=on_rebuild)
    except DownloadError:
        raise
    except package.PackageTooLarge as exc:
        raise DownloadError(f"{exc} Update InternHarness and run ih sync again. If it persists, report it.") from None
    except httpx.TimeoutException:
        raise DownloadError("The GitHub download timed out. Try ih sync again on a steadier connection.") from None
    except (httpx.ConnectError, httpx.ProxyError):
        raise DownloadError("Could not connect to GitHub. Check your internet connection and run ih sync again.") from None
    except (httpx.NetworkError, httpx.RemoteProtocolError):
        raise DownloadError("The GitHub connection dropped. Check your connection and run ih sync again.") from None
    except httpx.HTTPStatusError as exc:
        if not exc.response.is_redirect:
            raise DownloadError(
                f"GitHub returned HTTP {exc.response.status_code}. Run ih sync again later."
            ) from None
        raise DownloadError("GitHub returned an unexpected redirect. Run ih sync again later.") from None
    except (ValueError, TypeError, AttributeError, KeyError, EOFError, gzip.BadGzipFile, zlib.error, RecursionError):
        raise DownloadError("GitHub returned bad student data. Run ih sync after the next data update.") from None

    generation = _publish(cache, sha, *files)
    _write_pointer(cache, generation, sha, True, checked_at, new_etag)
    return _load_active(cache_path, cache)


def sync(root: Path, *, offline: bool = False, transport=None, on_rebuild=None) -> Snapshot | None:
    """Read locally in offline mode, or refresh using anonymous fixed-path GETs."""
    if offline:
        return active_snapshot(root, verify=True)
    root = root.resolve()
    cache_path = root / "public-cache"
    with _open_cache(root, create=True) as cache, writer_lock(cache, ".sync.lock"):
        try:
            previous = _load_active(cache_path, cache, verify=True)
        except CacheError:
            previous = None
        if (previous and previous.student_index_version == INDEX_VERSION
                and timedelta(0) <= utcnow() - parse_time(previous.checked_at) < CACHE_TTL):
            result = previous
        else:
            # No cookie jar state, credentials, proxy, or redirects are passed between requests.
            headers = {"Accept-Encoding": "identity", "User-Agent": "InternHarness/0.1"}
            with httpx.Client(
                transport=transport, headers=headers, trust_env=False, timeout=STALL_SECONDS,
                follow_redirects=False, event_hooks={"request": [_remove_cookie]},
            ) as client:
                result = _refresh(cache_path, cache, client, previous, on_rebuild=on_rebuild)
        del previous
        _prune_generations(cache, result.directory.name)
        return result


def _remove_cookie(request):
    request.headers.pop("Cookie", None)
