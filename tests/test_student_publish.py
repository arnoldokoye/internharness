import gzip
import json

import httpx
import pytest

from internharness.agent import snapshot
from internharness.agent.demand import build_index
from internharness.agent.local import json_bytes
from internharness.agent.snapshot import read_descriptions
from internharness.enrich import load_cache, sha256_text
from internharness.site_feed import build_site_feed, validate_site_feed
from internharness import student_package as package, student_publish as publish
from test_agent_snapshot import SHA_A, description_row, encoded_descriptions, feed, posting


def test_enrichment_reuses_analysis_and_publishes_the_site_subset(tmp_path, monkeypatch):
    full = feed()
    full["postings"][0]["location"] = "Boston, MA"
    full["postings"].extend([
        dict(posting("non_tech"), title="Sales Intern", role_family="Other", location="Boston, MA"),
        dict(posting("data"), title="Data Science Intern", role_family="Data", location="Boston, MA"),
        dict(posting("no_text"), location="Boston, MA"),
    ])
    text = "Minimum qualifications:\nExperience with Python or Java.\nPreferred qualifications:\nDocker experience."
    descriptions = {
        "data": description_row("data"), "non_tech": description_row("non_tech"),
        full["postings"][0]["id"]: description_row(text=text, sha256=sha256_text(text)),
    }
    directory, cache = tmp_path / "student", tmp_path / "analysis.gz"
    original = publish.analyze_posting
    analyzed = []

    def record(row, description):
        analyzed.append(row["id"])
        return original(row, description)

    monkeypatch.setattr(publish, "analyze_posting", record)

    def run():
        site = build_site_feed(full)
        assert all(row["skills"] is None for row in site["postings"])
        publish.prepare_student_feed(full, site, descriptions, package_dir=directory, analysis_cache=cache)
        assert validate_site_feed(site)
        student = json.loads(gzip.decompress((directory / package.FEED).read_bytes()))
        ids = {row["id"] for row in student["postings"]}
        assert ids == {row["id"] for row in site["postings"]}
        assert "non_tech" not in ids
        archive = (directory / package.DESCRIPTIONS).read_bytes()
        selected = read_descriptions(archive, set(descriptions))
        assert selected.keys() == {"data", full["postings"][0]["id"]}
        index = json.loads(gzip.decompress((directory / package.INDEX).read_bytes()))
        assert index == {"schema_version": 1, "index_version": publish.INDEX_VERSION,
                         **build_index(student, selected)}
        return {row["id"]: row["skills"] for row in site["postings"]}

    pid = full["postings"][0]["id"]
    assert run()[pid] == {
        "core": [{"any": ["java", "python"], "min": 1}],
        "preferred": [{"any": ["docker"], "min": 1}],
        "mentioned": ["docker", "java", "python"],
    }
    assert analyzed == [pid, "data", "no_text"]
    analyzed.clear()
    full["postings"][0]["company"] = "Renamed Employer"
    assert run()["no_text"] is None
    assert analyzed == []
    full["postings"][0]["location"] = "Chicago, IL"
    run()
    assert analyzed == [pid]
    analyzed.clear()
    full["postings"][0]["url"] = "https://example.com/new-job-url"
    new_text = text + "\nExperience using SQL is preferred."
    descriptions["data"] = description_row("data", text=new_text, sha256=sha256_text(new_text))
    run()
    assert analyzed == [pid, "data"]
    analyzed.clear()
    cache.write_bytes(b"broken")
    run()
    assert analyzed == [pid, "data", "no_text"]


def test_empty_first_run_writes_cache_and_size_failure_preserves_manifest(tmp_path, monkeypatch):
    full = dict(feed(), postings=[])
    site = build_site_feed(full)
    cache = tmp_path / "analysis.gz"
    publish.prepare_student_feed(full, site, {}, package_dir=tmp_path, analysis_cache=cache)
    assert publish.load_analysis(cache) == {}
    initial = (tmp_path / package.MANIFEST).read_bytes()
    monkeypatch.setitem(package.RAW_LIMITS, package.FEED, 1)
    with pytest.raises(package.PackageTooLarge, match="feed.json.gz uncompressed.*student limit"):
        publish.prepare_student_feed(full, site, {}, package_dir=tmp_path, analysis_cache=cache)
    assert (tmp_path / package.MANIFEST).read_bytes() == initial


def test_cache_checksum_size_and_invalid_entry_are_misses(tmp_path, monkeypatch, capsys):
    full = feed()
    full["postings"][0]["location"] = "Boston, MA"
    pid = full["postings"][0]["id"]
    cache = tmp_path / "analysis.gz"

    def prepare():
        site = build_site_feed(full)
        publish.prepare_student_feed(full, site, {pid: description_row()}, analysis_cache=cache)
        assert site["postings"][0]["skills"]["mentioned"]

    prepare()
    checksum, raw = gzip.decompress(cache.read_bytes()).split(b"\n", 1)
    with monkeypatch.context() as patch:
        patch.setattr(publish, "MAX_ANALYSIS", len(raw) - 1)
        assert publish.load_analysis(cache) is None

    capsys.readouterr()
    wrong_checksum = b"0" * 64
    assert checksum != wrong_checksum
    cache.write_bytes(gzip.compress(wrong_checksum + b"\n" + raw))
    prepare()
    assert "1 analyzed, 0 reused" in capsys.readouterr().out

    entries = json.loads(raw)
    entries[pid][1] = None
    invalid = json_bytes(entries)
    cache.write_bytes(gzip.compress(publish.digest(invalid).encode() + b"\n" + invalid))
    prepare()
    assert "1 analyzed, 0 reused" in capsys.readouterr().out


def test_publisher_and_client_agree_on_the_actual_package(tmp_path, capsys):
    full = feed()
    full["postings"][0]["location"] = "Boston, MA"
    full["postings"].append(dict(posting("bad"), location="Boston, MA"))
    site = build_site_feed(full)
    records = [description_row(), description_row("bad", fetched_at="bad timestamp")]
    archive = tmp_path / "raw.jsonl.gz"
    archive.write_bytes(encoded_descriptions(*records))
    assert set(load_cache(archive)) == {records[0]["id"]}
    assert "dropped 1 invalid records" in capsys.readouterr().out
    directory = tmp_path / "student"
    publish.prepare_student_feed(full, site, {row["id"]: row for row in records}, package_dir=directory)
    assert "dropped 1 invalid records" in capsys.readouterr().out
    assert next(row for row in site["postings"] if row["id"] == "bad")["skills"] is None

    def respond(request):
        if str(request.url) == snapshot.REF_URL:
            return httpx.Response(200, json={
                "ref": "refs/heads/data", "object": {"type": "commit", "sha": SHA_A},
            })
        assert request.url.path.startswith(f"/arnoldokoye/internharness/{SHA_A}/student/")
        return httpx.Response(200, content=(directory / request.url.path.split("/")[-1]).read_bytes())

    result = snapshot.sync(tmp_path, transport=httpx.MockTransport(respond))
    assert result.index()["families"]["swe"]["active"] == 2
    assert result.index()["families"]["swe"]["analyzed"] == 1
    assert result.description(records[0]["id"]) == records[0]["text"]
    assert result.description("bad") is None


def test_budgeted_runs_save_progress_and_match_one_full_run(tmp_path, monkeypatch):
    full = feed()
    full["postings"] = [dict(posting(name), location="Boston, MA") for name in ("a", "b", "c")]
    descriptions = {name: description_row(name) for name in ("a", "b", "c")}
    names = (package.MANIFEST, *package.RAW_LIMITS)

    def run(directory, budget=None):
        site = build_site_feed(full)
        left = publish.prepare_student_feed(
            full, site, descriptions, package_dir=directory, analysis_cache=directory / "analysis.gz",
            time_budget=budget,
        )
        assert validate_site_feed(site)
        return left, [row["skills"] is not None for row in site["postings"]]

    complete = tmp_path / "complete"
    assert run(complete) == (0, [True, True, True])

    # Each reading advances one second, so a budget of 1.5 allows one new posting per run.
    ticks = iter(range(1000))
    monkeypatch.setattr(publish.time, "monotonic", lambda: next(ticks))
    resumed = tmp_path / "resumed"
    assert run(resumed, 1.5) == (2, [True, False, False])
    assert not (resumed / package.MANIFEST).exists()
    assert run(resumed, 1.5) == (1, [True, True, False])
    assert run(resumed, 1.5) == (0, [True, True, True])
    assert all((resumed / name).read_bytes() == (complete / name).read_bytes() for name in names)
