"""Exercise the shard-to-state-to-feed CLI without contacting the ATS."""

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

import httpx
import yaml

from internharness import cli, enrich
from internharness.enrich import load_cache
from internharness.registry import Board, shard_index
from internharness.state import apply_poll, empty_state, listing_hash

BOARD = "greenhouse:geniussports"
POSTING = {
    "id": f"{BOARD}:7988854003",
    "ats": "greenhouse",
    "title": "Summer 2027 Engineering Internship",
    "company": "Genius Sports",
    "location": "",
    "url": "https://boards.greenhouse.io/geniussports/jobs/7988854003",
    "ats_published_at": "2026-12-11",
    "ats_updated_at": "2026-12-12T09:00:00Z",
    "term_guess": "summer 2027",
    "role_family": "Other",
    "us_flag": "Unknown",
}


def test_poll_merge_replay_and_field_projection(tmp_path, monkeypatch):
    timestamp = "2026-12-16T04:30:00.000000Z"
    monkeypatch.setattr(cli, "now", lambda: timestamp)
    present = True

    async def poll(boards):
        assert [board.key for board in boards] == [BOARD]
        return [{
            "board": BOARD, "ats": "greenhouse", "ok": True, "requests": 1,
            "postings": [POSTING] if present else [],
        }]

    monkeypatch.setattr(cli, "poll_boards", poll)
    shard = tmp_path / "shard.json"
    state = tmp_path / "data" / "state.json"
    feed = tmp_path / "site" / "feed"
    poll_args = ["poll", "--ats", "greenhouse", "--board", BOARD, "--out", str(shard)]
    merge_args = ["merge", str(shard), "--state", str(state), "--feed-dir", str(feed)]

    assert cli.main(poll_args) == cli.main(merge_args) == 0
    main = json.loads((feed / "v1.json").read_text())
    assert main["meta"]["boards_ok"] == {"greenhouse": 1}
    item, = main["postings"]
    assert item["tag_status"] == "pending"
    assert item["tags"] == {}
    assert item["first_seen_at"] == timestamp
    assert "ats_updated_at" not in item
    assert json.loads((feed / "new_today.json").read_text()) == main

    present = False
    timestamp = "2026-12-16T04:40:00.000000Z"
    assert cli.main(poll_args) == cli.main(merge_args) == cli.main(merge_args) == 0
    record = json.loads(state.read_text())["postings"][item["id"]]
    assert record["missing_count"] == 1
    assert record["closed_at"] is None


def test_merge_rejects_unknown_normalized_fields_without_writing(tmp_path, capsys):
    shard = tmp_path / "shard.json"
    state = tmp_path / "state.json"
    feed = tmp_path / "feed"
    shard.write_text(json.dumps({
        "schema_version": 1,
        "observed_at": "2026-12-16T04:30:00Z",
        "results": [{
            "board": BOARD, "ats": "greenhouse", "ok": True, "requests": 1,
            "postings": [POSTING | {"description": "public feed must reject this"}],
        }],
    }))
    assert cli.main(["merge", str(shard), "--state", str(state), "--feed-dir", str(feed)]) == 1
    assert "invalid posting" in capsys.readouterr().err
    assert not state.exists()
    assert not feed.exists()


def test_cli_enrich_and_merge_emit_tags_without_publishing_cache(tmp_path, monkeypatch):
    timestamp = "2026-12-16T06:00:00.000000Z"
    monkeypatch.setattr(cli, "now", lambda: timestamp)

    async def poll(boards):
        return [{
            "board": BOARD, "ats": "greenhouse", "ok": True, "complete": True, "requests": 1,
            "postings": [POSTING],
        }]

    monkeypatch.setattr(cli, "poll_boards", poll)

    shard = tmp_path / "shard.json"
    state = tmp_path / "data" / "state.json"
    cache = tmp_path / "data" / "state" / "descriptions.jsonl.gz"
    feed = tmp_path / "site" / "feed"

    assert cli.main(["poll", "--ats", "greenhouse", "--board", BOARD, "--out", str(shard)]) == 0
    assert cli.main(["merge", str(shard), "--state", str(state), "--feed-dir", str(feed)]) == 0

    # Seed cache and run enrich using cached description (no network needed) via patched enrich_state.
    async def fake_enrich(st, ca, **kwargs):
        from internharness.enrich import enrich_state
        import httpx

        def handler(_):
            return httpx.Response(200, json={
                "jobs": [{
                    "id": 7988854003,
                    "content": "<p>Pursuing a Bachelor's degree. Work visa sponsorship is not available for this role.</p>",
                }]
            })

        return await enrich_state(st, ca, transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(cli, "enrich_state", fake_enrich)
    assert cli.main(["enrich", "--state", str(state), "--cache", str(cache), "--feed-dir", str(feed)]) == 0

    assert cache.exists()
    assert not (feed / "descriptions.jsonl.gz").exists()
    assert list(sorted(p.name for p in feed.iterdir())) == ["new_today.json", "site_v1.json", "v1.json"]

    v1 = json.loads((feed / "v1.json").read_text())
    item, = v1["postings"]
    assert item["tag_status"] == "rules"
    assert item["tags"]["sponsorship"]["v"] == "not_offered"
    assert item["tags"]["degree"]["v"] == ["bachelors"]
    assert item["tags"]["term"]["v"] == "summer_2027"

    # Next merge cycle preserves and emits tags in feeds.
    timestamp = "2026-12-16T06:10:00.000000Z"
    assert cli.main(["poll", "--ats", "greenhouse", "--board", BOARD, "--out", str(shard)]) == 0
    assert cli.main(["merge", str(shard), "--state", str(state), "--feed-dir", str(feed)]) == 0
    v1_after = json.loads((feed / "v1.json").read_text())
    assert v1_after["postings"][0]["tag_status"] == "rules"
    assert v1_after["postings"][0]["tags"]["sponsorship"]["v"] == "not_offered"
    assert cli.main(["stats", "--state", str(state)]) == 0


def test_workflow_yaml_contains_enrich_cache_concurrency_and_pinned_actions():
    wf_path = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "poll.yml"
    raw = wf_path.read_text(encoding="utf-8")
    assert "group: internharness-poll" in raw
    assert "cancel-in-progress: false" in raw
    assert raw.index("Merge current shards") < raw.index("Enrich descriptions and apply rule tags") < raw.index("Commit data branch")
    assert "python -m internharness enrich --state data/state.json --cache data/state/descriptions.jsonl.gz" in raw
    merge_script = (wf_path.parents[2] / "cloud/merge_shards.sh").read_text(encoding="utf-8")
    assert "--seed-history data/seed_history.json" in merge_script
    assert "python -m cloud.download_shards" in raw
    assert "--workday-boards shards/advanced-workday.json" in raw
    assert "state/descriptions.jsonl.gz" in raw

    wf = yaml.safe_load(raw)
    assert wf["concurrency"]["group"] == "internharness-poll"
    assert wf["concurrency"]["cancel-in-progress"] is False

    merge_steps = wf["jobs"]["merge"]["steps"]
    names = [step.get("name", "") for step in merge_steps]
    download_idx = names.index("Download Workday shards")
    merge_idx = names.index("Merge current shards")
    enrich_idx = names.index("Enrich descriptions and apply rule tags")
    commit_idx = names.index("Commit data branch with conflict retry")
    assert download_idx < merge_idx < enrich_idx < commit_idx
    assert merge_steps[download_idx]["env"]["IH_SHARD_BUCKET"] == "${{ vars.IH_SHARD_BUCKET }}"
    assert merge_steps[merge_idx]["run"] == "bash cloud/merge_shards.sh"

    enrich_run = merge_steps[enrich_idx]["run"]
    assert "python -m internharness enrich" in enrich_run
    assert "data/state/descriptions.jsonl.gz" in enrich_run

    commit_run = merge_steps[commit_idx]["run"]
    assert "state/descriptions.jsonl.gz" in commit_run
    assert "bash cloud/merge_shards.sh" in commit_run
    assert "--workday-boards shards/advanced-workday.json" in commit_run
    for script in (enrich_run, commit_run):
        assert "--workday-details shards/workday-details.json" in script
        assert "--workday-backlog data/state/workday_backlog.json" in script
    assert commit_run.count("stage_feeds\n") == 2
    assert "git -C data add -f -- state/descriptions.jsonl.gz" in commit_run
    assert merge_steps[-1]["uses"].startswith("actions/upload-pages-artifact@")
    assert merge_steps[-1]["with"]["path"] == "site"

    for job in wf["jobs"].values():
        for step in job["steps"]:
            uses = step.get("uses")
            if uses and not uses.startswith("actions/deploy-pages@v"):
                ref = uses.split("@", 1)[1]
                assert len(ref) == 40, f"action not SHA-pinned: {uses}"


def test_merge_reports_only_workday_boards_that_advanced(tmp_path):
    path = tmp_path / "state.json"
    shard = tmp_path / "mixed.json"
    report = tmp_path / "advanced.json"
    args = ["merge", str(shard), "--state", str(path), "--feed-dir", str(tmp_path),
            "--workday-boards", str(report)]
    observed = "2026-12-17T07:00:00Z"
    replayed = {"ats": "workday", "board": "workday:replayed", "ok": True, "requests": 1, "postings": []}
    envelope = {"schema_version": 1, "observed_at": observed, "results": [replayed]}
    cli.write_json(shard, envelope)
    assert cli.main(args) == 0
    assert json.loads(report.read_text()) == ["workday:replayed"]

    envelope["results"].extend([
        dict(replayed, board="workday:advanced", complete=False),
        dict(replayed, board="workday:failed", ok=False),
        dict(replayed, board=BOARD, ats="greenhouse"),
    ])
    cli.write_json(shard, envelope)
    assert cli.main(args) == 0
    assert json.loads(report.read_text()) == ["workday:advanced"]
    assert cli.main(args) == 0
    assert json.loads(report.read_text()) == []


def test_workflow_merge_retries_fast_when_workday_shard_breaks_feed(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    shards = tmp_path / "shards"
    fast = {"ats": "greenhouse", "board": BOARD, "ok": True, "requests": 1, "postings": [POSTING]}
    workday = {
        "ats": "workday", "board": "workday:acme", "ok": True, "requests": 1,
        "postings": [dict(POSTING, id="workday:acme:1", ats="workday", ats_published_at="invalid")],
    }
    for name, row in (("fast.json", fast), ("workday-0.json", workday)):
        cli.write_json(
            shards / name, {"schema_version": 1, "observed_at": "2026-12-17T07:00:00Z", "results": [row]},
        )
    cli.write_json(shards / "advanced-workday.json", ["workday:stale-report"])
    cli.write_json(shards / "workday-details.json", {"workday:stale-report:1": {}})
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    python = bin_dir / "python"
    python.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} "$@"\n')
    python.chmod(0o755)
    result = subprocess.run(
        ["bash", str(repo / "cloud/merge_shards.sh")], cwd=tmp_path, capture_output=True, text=True,
        env={**os.environ, "PYTHONPATH": str(repo), "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"},
    )
    assert result.returncode == 0, result.stderr
    assert "Retrying with the fast shard only." in result.stdout
    assert json.loads((shards / "advanced-workday.json").read_text()) == []
    assert json.loads((shards / "workday-details.json").read_text()) == {}
    state = json.loads((tmp_path / "data/state.json").read_text())
    assert set(state["boards"]) == {BOARD}
    feed = json.loads((tmp_path / "site/feed/v1.json").read_text())
    assert [posting["id"] for posting in feed["postings"]] == [POSTING["id"]]


def test_workday_merge_enrich_handoff_queues_tags_and_guards_closure(tmp_path, monkeypatch):
    registry = tmp_path / "registry.csv"
    registry.write_text(
        "company,ats,token/tenant+site,source,verified_ok\nAcme,workday,acme/wd5/Careers,curated,true\n",
    )
    state, cache, shard, advanced, details, backlog = (
        tmp_path / name for name in ("state.json", "descriptions.jsonl.gz", "shard.json",
                                     "advanced.json", "details.json", "backlog.json")
    )
    merge_args = ["merge", str(shard), "--state", str(state), "--feed-dir", str(tmp_path / "feed"),
                  "--workday-boards", str(advanced), "--workday-details", str(details)]
    enrich_args = ["enrich", "--state", str(state), "--cache", str(cache), "--registry", str(registry),
                   "--workday-boards", str(advanced), "--workday-details", str(details),
                   "--workday-backlog", str(backlog)]
    calls = []

    def respond(request):
        calls.append(str(request.url))
        assert request.url.host == "boards-api.greenhouse.io"
        return httpx.Response(200, json={"jobs": [{"id": 7988854003, "content": "Requires Python"}]})

    monkeypatch.setattr(enrich, "CookieFreeTransport", lambda **kwargs: httpx.MockTransport(respond))
    wd_board = "workday:acme/wd5/careers"
    wd_host = "https://acme.wd5.myworkdayjobs.com"
    open_job, gone_job, seen_job, changed_job = [
        dict(
            POSTING,
            id=f"{wd_board}:{key}",
            ats="workday",
            title=f"Summer 2027 {key.title()} Engineering Internship",
            url=f"{wd_host}/Careers/job/{key}",
        )
        for key in ("open", "gone", "seen", "changed")
    ]

    def write_shard(observed, postings, lambda_details=None):
        monkeypatch.setattr(cli, "now", lambda: observed)
        row = {"ats": "workday", "board": wd_board, "ok": True, "complete": False,
               "requests": 1, "postings": postings}
        if lambda_details is not None:
            row["workday_details"] = lambda_details
        cli.write_json(shard, {"schema_version": 1, "observed_at": observed, "results": [
            row, {"ats": "greenhouse", "board": BOARD, "ok": True, "requests": 1, "postings": [POSTING]},
        ]})

    write_shard("2026-12-17T07:00:00.000000Z", [open_job])
    assert cli.main(merge_args) == 0
    write_shard("2026-12-17T07:30:00.000000Z", [open_job, gone_job, seen_job, changed_job])
    assert cli.main(merge_args) == cli.main(enrich_args) == 0
    queued = json.loads(backlog.read_text())
    assert [row["id"] for row in queued] == [job["id"] for job in (changed_job, gone_job, open_job, seen_job)]
    open_entry = next(row for row in queued if row["id"] == open_job["id"])
    assert open_entry == {"id": open_job["id"], "url": f"{wd_host}/wday/cxs/acme/Careers/job/open",
                          "listing_hash": listing_hash(open_job)}
    prior = json.loads(state.read_text())
    # A legacy closure-check timestamp must never block a matching description.
    prior["postings"][open_job["id"]]["detail_checked_at"] = "2026-12-17T09:00:00Z"
    cli.write_json(state, prior)

    lambda_details = {
        item["id"]: {"outcome": "gone", "listing_hash": item["listing_hash"]} for item in queued
    }
    lambda_details[open_job["id"]].update(
        outcome="ok", text="Spring 2027 internship. We will not sponsor visas.", start_date="2026-12-01",
    )
    lambda_details[changed_job["id"]].update(outcome="ok", text="Old listing", start_date=None)
    lambda_details[seen_job["id"]]["outcome"] = "failed"
    observed = "2026-12-17T08:00:00.000000Z"
    write_shard(observed, [seen_job, dict(changed_job, title="Updated title")], lambda_details)
    assert cli.main(merge_args) == cli.main(enrich_args) == 0
    records = json.loads(state.read_text())["postings"]
    assert records[open_job["id"]]["tags"]["sponsorship"]["v"] == "not_offered"
    assert records[open_job["id"]]["posting"]["ats_published_at"] == open_job["ats_published_at"]
    assert records[open_job["id"]]["last_seen_at"] == "2026-12-17T07:30:00.000000Z"
    assert records[open_job["id"]]["closed_at"] is None
    assert load_cache(cache)[open_job["id"]]["fetched_at"] == observed
    assert records[gone_job["id"]]["closed_at"] is None
    assert "detail_attempts" not in records[gone_job["id"]]
    assert records[seen_job["id"]]["closed_at"] is None
    assert records[seen_job["id"]]["detail_attempts"] == 1
    assert records[seen_job["id"]]["last_detail_attempt_at"] == observed
    assert records[changed_job["id"]]["tag_status"] == "pending"
    assert [row["id"] for row in json.loads(backlog.read_text())] == [
        changed_job["id"], gone_job["id"], seen_job["id"],
    ]
    assert cli.main(merge_args) == 0
    assert json.loads(details.read_text()) == {}
    assert calls == ["https://boards-api.greenhouse.io/v1/boards/geniussports/jobs?content=true"]


def test_workday_backlog_groups_duplicates_and_respects_bounds(monkeypatch):
    boards = [Board(f"tenant{i}", "workday", f"tenant{i}", "wd5", "Careers") for i in range(100)]
    same_shard = [board for board in boards if shard_index(board, 8) == 0][:6]
    other_shard = next(board for board in boards if shard_index(board, 8) != 0)
    boards = sorted([*same_shard, other_shard], key=lambda board: board.key)
    assert len(boards) == 7
    monkeypatch.setattr(enrich, "load_registry", lambda path: boards)
    observed = "2026-12-17T07:00:00.000000Z"
    rows = [
        {
            "ats": "workday", "board": board.key, "ok": True, "postings": [
                dict(POSTING, id=f"{board.key}:{index:02}", ats="workday",
                     url=f"https://{board.host}/{board.site}/job/{index:02}")
                for index in range(21)
            ],
        }
        for board in boards
    ]
    state = apply_poll(empty_state(), rows, observed_at=observed)
    backlog = enrich.build_workday_backlog(state, {})
    assert len(backlog) == 7
    assert all(item["sibling_count"] == 20 for item in backlog)
    assert len(json.dumps(backlog, separators=(",", ":")).encode()) <= enrich.MAX_BACKLOG_BYTES


def test_cli_poll_emits_structured_json_summary_with_failure_reasons(tmp_path, monkeypatch, capsys):
    async def fake_poll(boards):
        return [
            {"board": BOARD, "ats": "greenhouse", "ok": False, "error": "ReadTimeout, retry budget exhausted",
             "requests": 3, "postings": [], "statuses": [0, 0, 0]},
        ]

    monkeypatch.setattr(cli, "poll_boards", fake_poll)
    shard = tmp_path / "shard.json"
    assert cli.main(["poll", "--ats", "greenhouse", "--board", BOARD, "--out", str(shard)]) == 0
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert len(lines) == 1
    metrics = json.loads(lines[0])
    assert metrics["event"] == "poll_summary"
    assert metrics["boards_attempted"] == 1
    assert metrics["boards_ok"] == 0
    assert metrics["board_failures"] == {"timeout": 1}


def test_workflow_fast_poll_uses_rotate_and_max_seconds():
    wf_path = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "poll.yml"
    wf = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
    fast_runs = [step["run"] for step in wf["jobs"]["fast"]["steps"] if "run" in step]
    poll_cmd = next(cmd for cmd in fast_runs if "internharness poll" in cmd)
    assert "--rotate" in poll_cmd
    assert "--max-seconds 600" in poll_cmd


def test_poll_max_seconds_omits_unfinished_and_prints_left_out_count(tmp_path, monkeypatch, capsys):
    reg = tmp_path / "boards.csv"
    reg.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "FastCo,greenhouse,fastco,curated,true,every\n"
        "SlowCo,workable,slowco,curated,true,rotate\n",
        encoding="utf-8",
    )

    async def fake_poll(boards, *, remaining_poll_seconds=None):
        assert remaining_poll_seconds is not None
        assert remaining_poll_seconds() > 0
        # Only FastCo finishes before deadline; SlowCo is omitted.
        return [{
            "board": "greenhouse:fastco", "ats": "greenhouse", "ok": True,
            "complete": True, "requests": 1, "postings": [], "statuses": [200],
        }]

    monkeypatch.setattr(cli, "poll_boards", fake_poll)
    shard = tmp_path / "shard.json"
    assert cli.main(["poll", "--registry", str(reg), "--max-seconds", "10", "--out", str(shard)]) == 0
    out = capsys.readouterr().out
    assert "left out 1 of 2 boards" in out
    data = json.loads(shard.read_text(encoding="utf-8"))
    assert [row["board"] for row in data["results"]] == ["greenhouse:fastco"]

    # Non-positive --max-seconds is rejected.
    assert cli.main(["poll", "--registry", str(reg), "--max-seconds", "0", "--out", str(shard)]) == 1


def test_rotation_deadline_and_failure_never_close_or_count_misses(tmp_path, monkeypatch):
    from internharness.registry import ROTATE_SLOT_SECONDS, ROTATE_SLOTS, rotate_slot
    from internharness.state import close_stale_postings

    reg = tmp_path / "boards.csv"
    reg.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "EveryCo,greenhouse,everyco,curated,true,every\n"
        "RotCo,ashby,rotco,board_universe,true,rotate\n"
        "DeadlineCo,lever,deadlineco,curated,true,every\n"
        "FailCo,smartrecruiters,failco,curated,true,every\n",
        encoding="utf-8",
    )

    def make_posting(board_key, ats, company):
        return {
            "id": f"{board_key}:p1",
            "ats": ats,
            "title": "Software Engineering Intern",
            "company": company,
            "location": "New York, NY",
            "url": f"https://example.com/{ats}/p1",
            "ats_published_at": "2026-12-10",
            "ats_updated_at": None,
            "term_guess": None,
            "role_family": "CS",
            "us_flag": "US",
        }

    all_postings = {
        "greenhouse:everyco": make_posting("greenhouse:everyco", "greenhouse", "EveryCo"),
        "ashby:rotco": make_posting("ashby:rotco", "ashby", "RotCo"),
        "lever:deadlineco": make_posting("lever:deadlineco", "lever", "DeadlineCo"),
        "smartrecruiters:failco": make_posting("smartrecruiters:failco", "smartrecruiters", "FailCo"),
    }

    state_path = tmp_path / "state.json"
    feed_dir = tmp_path / "feed"
    shard_path = tmp_path / "shard.json"

    # Run 0: all 4 boards succeed without --rotate or deadline.
    ts = "2026-12-16T00:00:00.000000Z"
    monkeypatch.setattr(cli, "now", lambda: ts)

    async def poll_all(boards, **kwargs):
        return [
            {
                "board": b.key, "ats": b.ats, "ok": True, "complete": True,
                "requests": 1, "postings": [all_postings[b.key]], "statuses": [200],
            }
            for b in boards
        ]

    monkeypatch.setattr(cli, "poll_boards", poll_all)
    assert cli.main(["poll", "--registry", str(reg), "--out", str(shard_path)]) == 0
    assert cli.main(["merge", str(shard_path), "--state", str(state_path), "--feed-dir", str(feed_dir)]) == 0

    # Pick an epoch where ashby:rotco is NOT in the active rotation slot.
    rot_board = Board("RotCo", "ashby", "rotco", poll="rotate")
    off_slot = (rotate_slot(rot_board) + 1) % ROTATE_SLOTS
    off_epoch = off_slot * ROTATE_SLOT_SECONDS
    monkeypatch.setattr("internharness.registry.time.time", lambda: off_epoch)

    # Next 4 runs (over 2 days): rotco skipped by rotation, deadlineco omitted by deadline, failco fails.
    async def poll_partial(boards, *, remaining_poll_seconds=None):
        keys = {b.key for b in boards}
        assert "ashby:rotco" not in keys
        out = []
        for b in boards:
            if b.key == "lever:deadlineco":
                continue  # omitted by deadline
            if b.key == "smartrecruiters:failco":
                out.append({
                    "board": b.key, "ats": b.ats, "ok": False, "complete": False,
                    "requests": 3, "postings": [], "error": "HTTP 503", "statuses": [503, 503, 503],
                })
            else:
                out.append({
                    "board": b.key, "ats": b.ats, "ok": True, "complete": True,
                    "requests": 1, "postings": [all_postings[b.key]], "statuses": [200],
                })
        return out

    monkeypatch.setattr(cli, "poll_boards", poll_partial)
    for hour in (6, 12, 24, 48):
        day = 16 + hour // 24
        hr = hour % 24
        ts = f"2026-12-{day:02d}T{hr:02d}:00:00.000000Z"
        assert cli.main([
            "poll", "--registry", str(reg), "--rotate", "--max-seconds", "60", "--out", str(shard_path),
        ]) == 0
        assert cli.main(["merge", str(shard_path), "--state", str(state_path), "--feed-dir", str(feed_dir)]) == 0

        # Also run close_stale_postings the exact way enrich_state calls it.
        st = json.loads(state_path.read_text(encoding="utf-8"))
        closed = close_stale_postings(
            {"boards": st["boards"], "postings": st["postings"]},
            observed_at=ts,
        )
        assert closed == []

    final_state = json.loads(state_path.read_text(encoding="utf-8"))
    for board_key in all_postings:
        rec = final_state["postings"][f"{board_key}:p1"]
        assert rec["missing_count"] == 0, f"{board_key} should not accrue misses"
        assert rec["closed_at"] is None, f"{board_key} should not be closed"
