"""Replay the publish steps against local bare Git origins."""

import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest
import yaml

from internharness import student_package as package
from internharness.cli import write_json
from internharness.enrich import save_cache
from internharness.state import empty_state
from test_agent_snapshot import DESCRIPTION, feed


NORMAL_FEEDS = ("v1.json", "new_today.json", "site_v1.json")
ANALYSIS = "state/student-analysis.json.gz"
MEMBERS = tuple(f"student/{name}" for name in (package.MANIFEST, *package.RAW_LIMITS))
BOARD = "greenhouse:runner"


@pytest.mark.parametrize("scenario", [
    "first-run", "legacy", "normal-failure", "retry-failure", "lease-conflict", "retry-wrong-type",
    "out-of-time",
])
def test_shallow_checkout_recovers_after_competing_fast_forward(tmp_path, scenario):
    repo = Path(__file__).resolve().parents[1]
    workflow = yaml.safe_load((repo / ".github/workflows/poll.yml").read_text())
    steps = {step.get("name"): step["run"] for step in workflow["jobs"]["merge"]["steps"] if "run" in step}
    remote, writer, runner = (tmp_path / name for name in ("remote.git", "writer", "runner"))
    writer.mkdir()
    now = datetime.now(timezone.utc)
    observed = now.isoformat()

    # Still run the student CLI on fault injection. A file at its output directory makes it fail.
    python = tmp_path / "python"
    python.write_text("""#!/bin/bash
if [ -n "${FAIL_BUILD:-}" ] && [ "$*" != "${*%--package-dir*}" ]; then
    count=$(cat build-count 2>/dev/null || echo 0)
    ((count+=1))
    echo "$count" > build-count
    if [ "$count" = "$FAIL_BUILD" ]; then
        path=${@: -1}
        rm -r -- "$path" 2>/dev/null || true
        touch "$path"
    fi
fi
""" + f'exec {shlex.quote(sys.executable)} "$@"\n')
    python.chmod(0o755)
    env = {
        **os.environ,
        "GIT_ALLOW_PROTOCOL": "file",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GITHUB_RUN_ID": "123",
        "LC_ALL": "C",
        "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        "PYTHONPATH": str(repo),
        "RUNNER_TEMP": str(tmp_path),
    }

    def run(cwd, *args):
        result = subprocess.run(args, cwd=cwd, env=env, capture_output=True, timeout=30)
        assert result.returncode == 0, (result.stdout + result.stderr).decode(errors="replace")
        return result

    def commit(cwd, message):
        run(cwd, "git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
            "commit", "--allow-empty", "-m", message)

    def step(cwd, name):
        return run(cwd, "bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", steps[name])

    def blob(path):
        return run(remote, "git", "show", f"refs/heads/data:{path}").stdout

    def prepare_runner(cwd, ids, observed_at=observed):
        cwd.mkdir()
        run(cwd, "git", "init", "-b", "main")
        commit(cwd, "Seed workflow checkout")
        run(cwd, "git", "remote", "add", "origin", remote.as_uri())
        (cwd / "cloud").mkdir()
        shutil.copyfile(repo / "cloud/merge_shards.sh", cwd / "cloud/merge_shards.sh")
        step(cwd, "Check out state branch")
        postings = [{
            "id": f"{BOARD}:{job}", "ats": "greenhouse", "ats_published_at": observed[:10],
            "ats_updated_at": None, "term_guess": None,
            "company": "Example", "title": "Software Engineering Intern", "location": "Boston, MA",
            "url": f"https://boards.greenhouse.io/runner/jobs/{job}", "role_family": "CS", "us_flag": "yes",
        } for job in ids]
        write_json(cwd / "shards/fast.json", {
            "schema_version": 1, "observed_at": observed_at,
            "results": [{
                "ats": "greenhouse", "board": BOARD, "ok": True, "requests": 1, "postings": postings,
                "descriptions": {row["id"]: DESCRIPTION for row in postings},
            }],
        })
        step(cwd, "Merge current shards")
        step(cwd, "Enrich descriptions and apply rule tags")

    run(tmp_path, "git", "init", "--bare", str(remote))
    run(writer, "git", "init", "-b", "data")
    run(writer, "git", "remote", "add", "origin", remote.as_uri())
    if scenario != "first-run":
        write_json(writer / "state.json", empty_state())
        save_cache(writer / "state/descriptions.jsonl.gz", {})
        write_json(writer / "site/feed/v1.json", dict(feed(), postings=[]))
        run(writer, "git", "add", ".")
        commit(writer, "Seed legacy data")
        run(writer, "git", "push", "origin", "data")

    known_package = {}
    if scenario in {"normal-failure", "retry-failure", "retry-wrong-type"}:
        seed_runner = tmp_path / "seed"
        prepare_runner(seed_runner, ("1",), (now - timedelta(seconds=1)).isoformat())
        step(seed_runner, "Commit data branch with conflict retry")
        known_package = {path: blob(path) for path in (*MEMBERS, ANALYSIS)}
        run(writer, "git", "fetch", "origin", "data")
        run(writer, "git", "reset", "--hard", "FETCH_HEAD")

    if scenario == "out-of-time":
        slow_runner = tmp_path / "slow"
        prepare_runner(slow_runner, ("1", "2"), (now - timedelta(seconds=1)).isoformat())
        env["STUDENT_TIME_BUDGET"] = "0"
        stopped = step(slow_runner, "Commit data branch with conflict retry")
        del env["STUDENT_TIME_BUDGET"]
        assert b"::notice::Student analysis is unfinished" in stopped.stdout
        assert len(json.loads(blob("site/feed/site_v1.json"))["postings"]) == 2
        published = run(remote, "git", "ls-tree", "-r", "--name-only", "data").stdout.decode().split()
        assert ANALYSIS in published
        assert not set(MEMBERS) & set(published)

    prepare_runner(runner, ("1", "2"))
    conflict = scenario in {"lease-conflict", "retry-failure", "retry-wrong-type"}
    if conflict:
        assert run(runner, "git", "rev-parse", "--is-shallow-repository").stdout.strip() == b"true"
        competing_state = json.loads((writer / "state.json").read_text())
        competing_state["boards"]["greenhouse:writer"] = {
            "ats": "greenhouse", "last_success_at": observed, "last_result_ids": [], "complete": True,
        }
        write_json(writer / "state.json", competing_state)
        if scenario == "retry-wrong-type":
            bad_path = writer / ANALYSIS
            bad_path.unlink()
            bad_path.mkdir()
            (bad_path / "tracked").write_text("wrong cache path type")
            known_package.pop(ANALYSIS)
            known_package[f"{ANALYSIS}/tracked"] = b"wrong cache path type"
        run(writer, "git", "add", "-A")
        commit(writer, "Record competing observation")
        run(writer, "git", "push", "origin", "data")

    if scenario in {"normal-failure", "retry-failure"}:
        env["FAIL_BUILD"] = "1" if scenario == "normal-failure" else "2"

    result = step(runner, "Commit data branch with conflict retry")
    assert (b"[rejected]" in result.stderr) == conflict
    assert run(remote, "git", "rev-list", "--count", "data").stdout.strip() == b"1"
    assert run(remote, "git", "log", "-1", "--format=%s", "data").stdout.strip() == b"Update internship feed for run 123"
    state = json.loads(blob("state.json"))
    assert set(state["boards"]) == ({BOARD, "greenhouse:writer"} if conflict else {BOARD})

    for name in NORMAL_FEEDS:
        assert blob(f"site/feed/{name}") == (runner / "site/feed" / name).read_bytes()
    assert blob("state/descriptions.jsonl.gz").startswith(b"\x1f\x8b")
    site = json.loads(blob("site/feed/site_v1.json"))
    assert {row["id"] for row in site["postings"]} == {f"{BOARD}:1", f"{BOARD}:2"}
    student_feed = json.loads(gzip.decompress(blob(f"student/{package.FEED}")))
    manifest = json.loads(blob(f"student/{package.MANIFEST}"))
    assert manifest["digests"] == {name: sha256(blob(f"student/{name}")).hexdigest() for name in package.RAW_LIMITS}
    if known_package:
        assert b"::warning::Student package update failed" in result.stdout
        assert all(blob(path) == body for path, body in known_package.items())
        assert [row["id"] for row in student_feed["postings"]] == [f"{BOARD}:1"]
        skills = {row["id"]: row["skills"] for row in site["postings"]}
        assert skills[f"{BOARD}:1"]["mentioned"] == ["docker", "python", "rest_api"]
        if scenario == "normal-failure":
            assert skills[f"{BOARD}:2"] is None
        elif scenario == "retry-failure":
            assert skills[f"{BOARD}:2"] == skills[f"{BOARD}:1"]
    else:
        assert b"::warning::" not in result.stdout
        assert {row["id"] for row in student_feed["postings"]} == {f"{BOARD}:1", f"{BOARD}:2"}
        assert student_feed["meta"]["generated_at"] == site["meta"]["generated_at"]
        assert all(row["skills"] for row in site["postings"])
        if conflict:
            assert b"Student analysis: 2 analyzed, 0 reused." in result.stdout
            assert b"Student analysis: 0 analyzed, 2 reused." in result.stdout
