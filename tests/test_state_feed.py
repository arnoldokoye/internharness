import pytest

from internharness import cli
from internharness.feed import build_feeds, validate_feed, validate_tags
from internharness.site_feed import build_site_feed
from internharness.state import STALE_DAYS, apply_poll, close_posting, close_stale_postings, empty_state, load_state

ROW = {
    "id": "greenhouse:foo:1",
    "company": "Foo",
    "title": "Intern",
    "location": "US",
    "url": "https://example.test/1",
    "ats": "greenhouse",
    "ats_published_at": None,
    "ats_updated_at": None,
    "term_guess": None,
    "role_family": "CS",
    "us_flag": "US",
}


def poll(ok, rows=(), *, complete=True, board="greenhouse:foo", ats="greenhouse"):
    return {
        "board": board,
        "ats": ats,
        "ok": ok,
        "complete": complete,
        "postings": list(rows),
        "requests": 1,
    }


def observe(state, time, *, ok=True, rows=(), complete=True, board="greenhouse:foo", ats="greenhouse", day="2026-12-16"):
    return apply_poll(
        state,
        [poll(ok, rows, complete=complete, board=board, ats=ats)],
        observed_at=f"{day}T{time}Z",
    )


def test_new_path_and_closure(tmp_path):
    assert load_state(tmp_path / "new.json") == empty_state()
    state = observe(empty_state(), "12:00:00", rows=[ROW])
    state = observe(state, "12:01:00")
    state = observe(state, "12:02:00", ok=False)
    state = observe(state, "12:03:00", ok=False)
    posting = state["postings"][ROW["id"]]
    assert posting["missing_count"] == 1
    assert posting["closed_at"] is None
    assert state["boards"]["greenhouse:foo"]["last_success_at"] == "2026-12-16T12:01:00Z"
    state = observe(state, "12:04:00")
    state = observe(state, "12:05:00")
    assert state["postings"][ROW["id"]]["closed_at"] == "2026-12-16T12:04:00Z"


def test_reopen_preserves_first_seen():
    state = observe(empty_state(), "12:00:00", rows=[ROW])
    state = observe(state, "12:01:00")
    state = observe(state, "12:02:00")
    state = observe(state, "12:03:00", rows=[ROW])
    posting = state["postings"][ROW["id"]]
    assert posting["first_seen_at"] == "2026-12-16T12:00:00Z"
    assert posting["last_seen_at"] == "2026-12-16T12:03:00Z"
    assert posting["missing_count"] == 0
    assert posting["closed_at"] is None


def test_merge_leaves_absent_workday_board_and_posting_untouched(tmp_path):
    board = "workday:example/wd5/careers"
    row = ROW | {"id": f"{board}:R1", "ats": "workday"}
    initial = apply_poll(
        empty_state(),
        [poll(True, [row], complete=False, board=board, ats="workday") | {"deep_cursors": {"intern": 120}}],
        observed_at="2026-11-16T12:00:00Z",
    )
    state_path = tmp_path / "state.json"
    fast_path = tmp_path / "fast.json"
    feed_dir = tmp_path / "feed"
    cli.write_json(state_path, initial)
    cli.write_json(fast_path, {
        "schema_version": 1,
        "observed_at": "2026-12-16T12:00:00Z",
        "results": [poll(True, [ROW])],
    })

    assert cli.main(["merge", str(fast_path), "--state", str(state_path), "--feed-dir", str(feed_dir)]) == 0

    merged = load_state(state_path)
    assert merged["boards"][board] == initial["boards"][board]
    assert merged["postings"][row["id"]] == initial["postings"][row["id"]]
    assert merged["postings"][ROW["id"]]["last_seen_at"] == "2026-12-16T12:00:00.000000Z"


def test_feed_allowlist_and_today_et():
    before_midnight = ROW | {"id": "greenhouse:foo:old"}
    at_midnight = ROW | {"location": "", "us_flag": "Unknown"}
    state = observe(empty_state(), "04:59:59", rows=[before_midnight])
    state = observe(state, "05:00:00", rows=[before_midnight, at_midnight])
    state = observe(state, "05:01:00", rows=[before_midnight])
    state = observe(state, "05:02:00", rows=[before_midnight])
    main, today = build_feeds(state, [poll(True)], generated_at="2026-12-16T05:02:00Z")
    assert [row["id"] for row in main["postings"]] == [before_midnight["id"]]
    assert [row["id"] for row in today["postings"]] == [at_midnight["id"]]
    with pytest.raises(ValueError, match="exactly meta and postings"):
        validate_feed(main | {"extra": 1})
    published = today["postings"][0]
    with pytest.raises(ValueError, match="posting keys"):
        validate_feed(today | {"postings": [published | {"description": "extra field"}]})


def test_feed_requires_timezone_and_valid_counts():
    with pytest.raises(ValueError, match="timezone"):
        build_feeds(empty_state(), [], generated_at="2026-12-16T05:00:00")
    invalid = {
        "meta": {
            "generated_at": "2026-12-16T05:00:00Z",
            "boards_ok": {"greenhouse": 2},
            "boards_total": {"greenhouse": 1},
        },
        "postings": [],
    }
    with pytest.raises(ValueError, match="cannot exceed"):
        validate_feed(invalid)


def test_truncated_workday_board_never_closes_unseen_postings():
    wd_board = "workday:nvidia/wd5/nvidiaexternalcareersite"
    row_a = ROW | {"id": f"{wd_board}:R1", "ats": "workday", "url": "https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite/job/SC/Intern_R1"}
    row_b = ROW | {"id": f"{wd_board}:R2", "ats": "workday", "url": "https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite/job/SC/Intern_R2"}

    state = observe(empty_state(), "12:00:00", rows=[row_a], complete=False, board=wd_board, ats="workday")
    # Relevance reshuffles: row_a drops out of top 100 for 5 consecutive polls.
    for minute in ("12:10:00", "12:20:00", "12:30:00", "12:40:00", "12:50:00"):
        state = observe(state, minute, rows=[row_b], complete=False, board=wd_board, ats="workday")

    rec_a = state["postings"][row_a["id"]]
    assert rec_a["missing_count"] == 0
    assert rec_a["closed_at"] is None
    assert state["boards"][wd_board]["complete"] is False
    # Returned row_b was added and refreshed normally.
    assert state["postings"][row_b["id"]]["last_seen_at"] == "2026-12-16T12:50:00Z"


def test_incomplete_board_stale_rule_closes_after_21_days():
    assert STALE_DAYS == 21
    wd_board = "workday:adobe/wd5/external_experienced"
    row_a = ROW | {"id": f"{wd_board}:R1", "ats": "workday", "url": "https://adobe.wd5.myworkdayjobs.com/external_experienced/job/SJ/Intern_R1"}
    row_b = ROW | {"id": f"{wd_board}:R2", "ats": "workday", "url": "https://adobe.wd5.myworkdayjobs.com/external_experienced/job/SJ/Intern_R2"}

    state = observe(empty_state(), "12:00:00", rows=[row_a], complete=False, board=wd_board, ats="workday", day="2026-12-01")
    # 20 days 23 hours later: still open.
    state = observe(state, "11:00:00", rows=[row_b], complete=False, board=wd_board, ats="workday", day="2026-12-22")
    assert state["postings"][row_a["id"]]["closed_at"] is None
    assert state["postings"][row_a["id"]]["missing_count"] == 0

    # Exactly 21 days after last_seen_at: closes via stale rule.
    state = observe(state, "12:00:00", rows=[row_b], complete=False, board=wd_board, ats="workday", day="2026-12-22")
    assert state["postings"][row_a["id"]]["closed_at"] == "2026-12-22T12:00:00Z"


def test_replay_protection_holds_for_complete_and_incomplete_boards():
    state = observe(empty_state(), "12:00:00", rows=[ROW], complete=True)
    state = observe(state, "12:10:00", rows=[], complete=True)
    # Replaying the exact same timestamp (or an older one) must not increment missing_count.
    state = observe(state, "12:10:00", rows=[], complete=True)
    state = observe(state, "12:05:00", rows=[], complete=True)
    assert state["postings"][ROW["id"]]["missing_count"] == 1
    assert state["postings"][ROW["id"]]["closed_at"] is None


def test_detail_closure_helper_closes_active_posting():
    state = observe(empty_state(), "12:00:00", rows=[ROW], complete=False)
    assert close_posting(state, ROW["id"], closed_at="2026-12-16T12:15:00Z") is True
    assert state["postings"][ROW["id"]]["closed_at"] == "2026-12-16T12:15:00Z"
    assert close_posting(state, ROW["id"], closed_at="2026-12-16T12:20:00Z") is False


def test_validate_feed_strict_tag_shape_and_statuses():
    valid_tags = {
        "citizenship": {"v": "required", "src": "rules", "ev": "US citizenship required"},
        "sponsorship": {"v": "not_offered", "src": "rules", "ev": "We do not sponsor visas."},
        "class_years": {"v": [2027, 2028], "src": "rules", "ev": "Graduating in 2027 or 2028"},
        "degree": {"v": ["bachelors", "masters"], "src": "rules", "ev": "Pursuing a Bachelor's or Master's degree"},
        "term": {"v": "summer_2027", "src": "rules", "ev": "Summer 2027 Internship"},
        "work_mode": {"v": "hybrid", "src": "rules", "ev": "This is a hybrid role in Seattle."},
    }
    assert validate_tags(valid_tags) is True

    state = observe(empty_state(), "12:00:00", rows=[ROW])
    for status in ("pending", "rules", "model", "reviewed"):
        state["postings"][ROW["id"]]["tags"] = valid_tags if status != "pending" else {}
        state["postings"][ROW["id"]]["tag_status"] = status
        main, _ = build_feeds(state, [poll(True)], generated_at="2026-12-16T12:00:00Z")
        assert main["postings"][0]["tag_status"] == status

    bad_cases = [
        {"unknown_key": {"v": "x", "src": "rules", "ev": "x"}},
        {"citizenship": {"v": "yes", "src": "rules", "ev": "US citizen"}},
        {"sponsorship": {"v": "not_offered", "src": "magic", "ev": "No sponsorship"}},
        {"sponsorship": {"v": "not_offered", "src": "rules", "ev": "x" * 141}},
        {"sponsorship": {"v": "not_offered", "src": "rules", "ev": "   "}},
        {"class_years": {"v": [], "src": "rules", "ev": "2027"}},
        {"class_years": {"v": [2028, 2027], "src": "rules", "ev": "2027-2028"}},
        {"class_years": {"v": [True], "src": "rules", "ev": "2027"}},
        {"degree": {"v": ["high_school"], "src": "rules", "ev": "high school"}},
        {"term": {"v": "summer 2027", "src": "rules", "ev": "Summer 2027"}},
        {"work_mode": {"v": "in_office", "src": "rules", "ev": "in office"}},
        {"citizenship": {"v": "required", "src": "rules"}},
    ]
    for bad in bad_cases:
        with pytest.raises(ValueError):
            validate_tags(bad)

    main, _ = build_feeds(state, [poll(True)], generated_at="2026-12-16T12:00:00Z")
    with pytest.raises(ValueError, match="tag_status"):
        validate_feed(main | {"postings": [main["postings"][0] | {"tag_status": "unknown"}]})


def test_first_seen_exact_lifecycle_and_feed_validation():
    row_initial = ROW | {"id": "greenhouse:foo:initial"}
    row_seeded = ROW | {"id": "greenhouse:foo:seeded"}
    row_later = ROW | {"id": "greenhouse:foo:later"}

    seed = {
        row_seeded["id"]: {
            "first_seen_at": "2026-11-01T12:00:00Z",
            "posted": "2026-10-30",
        }
    }
    # First successful poll of board: unseeded existing row gets first_seen_exact=False, seeded row gets True.
    state = apply_poll(
        empty_state(),
        [poll(True, [row_initial, row_seeded])],
        observed_at="2026-12-16T10:00:00Z",
        seed_history=seed,
    )
    assert state["postings"][row_initial["id"]]["first_seen_exact"] is False
    assert state["postings"][row_seeded["id"]]["first_seen_exact"] is True
    assert state["postings"][row_seeded["id"]]["first_seen_at"] == "2026-11-01T12:00:00Z"

    # Second successful poll of board: newly observed row gets first_seen_exact=True.
    state = apply_poll(
        state,
        [poll(True, [row_initial, row_seeded, row_later])],
        observed_at="2026-12-16T10:10:00Z",
        seed_history=seed,
    )
    assert state["postings"][row_initial["id"]]["first_seen_exact"] is False
    assert state["postings"][row_seeded["id"]]["first_seen_exact"] is True
    assert state["postings"][row_later["id"]]["first_seen_exact"] is True

    main, _ = build_feeds(state, [poll(True)], generated_at="2026-12-16T10:10:00Z")
    by_id = {r["id"]: r for r in main["postings"]}
    assert by_id[row_initial["id"]]["first_seen_exact"] is False
    assert by_id[row_seeded["id"]]["first_seen_exact"] is True
    assert by_id[row_later["id"]]["first_seen_exact"] is True

    for bad_val in (1, 0, "true", None):
        with pytest.raises(ValueError, match="first_seen_exact"):
            validate_feed(main | {"postings": [main["postings"][0] | {"first_seen_exact": bad_val}]})


def test_retired_complete_board_closes_postings_after_stale_days():
    state = observe(empty_state(), "12:00:00", rows=[ROW], complete=True, day="2026-12-01")
    # Still open before STALE_DAYS.
    assert close_stale_postings(state, observed_at="2026-12-21T12:00:00Z") == []
    assert state["postings"][ROW["id"]]["closed_at"] is None
    # Board was removed from boards.csv and has had no successful poll for STALE_DAYS -> closes.
    closed = close_stale_postings(state, observed_at="2026-12-22T12:00:00Z")
    assert closed == [ROW["id"]]
    assert state["postings"][ROW["id"]]["closed_at"] == "2026-12-22T12:00:00Z"


def test_feed_optional_description_source_validation():
    wd_board = "workday:acme/wd5/careers"
    row_a = ROW | {"id": f"{wd_board}:R1", "ats": "workday", "url": "https://acme.wd5.myworkdayjobs.com/Careers/job/R1"}
    row_b = ROW | {"id": f"{wd_board}:R2", "ats": "workday", "url": "https://acme.wd5.myworkdayjobs.com/Careers/job/R2"}
    state = observe(empty_state(), "12:00:00", rows=[row_a, row_b], board=wd_board, ats="workday")
    state["postings"][row_a["id"]]["description_source"] = "cxs"
    state["postings"][row_b["id"]]["description_source"] = f"sibling:{row_a['id']}"

    main, _ = build_feeds(state, [poll(True, board=wd_board, ats="workday")], generated_at="2026-12-16T12:00:00Z")
    by_id = {r["id"]: r for r in main["postings"]}
    assert by_id[row_a["id"]]["description_source"] == "cxs"
    assert by_id[row_b["id"]]["description_source"] == f"sibling:{row_a['id']}"

    # Cross-tenant sibling source must fail validation.
    bad_cross = by_id[row_b["id"]] | {"description_source": "sibling:workday:other/wd5/careers:R1"}
    with pytest.raises(ValueError, match="description_source"):
        validate_feed(main | {"postings": [bad_cross]})

    # Arbitrary string must fail validation.
    bad_src = by_id[row_a["id"]] | {"description_source": "scraped"}
    with pytest.raises(ValueError, match="description_source"):
        validate_feed(main | {"postings": [bad_src]})


def test_board_counts_include_boards_polled_by_other_runs():
    from internharness.feed import build_feeds

    now = "2026-12-18T19:00:00Z"
    state = {"postings": {}, "boards": {
        "greenhouse:a": {"ats": "greenhouse", "last_success_at": "2026-12-18T18:50:00Z"},
        "workday:b": {"ats": "workday", "last_success_at": "2026-12-18T18:30:00Z"},
        "workday:c": {"ats": "workday", "last_success_at": "2026-12-17T10:00:00Z"},
        "workday:d": {"ats": "workday"},
    }}
    fast_only = [{"ats": "greenhouse", "board": "greenhouse:a", "ok": True}]
    main, _ = build_feeds(state, fast_only, generated_at=now)
    assert main["meta"]["boards_total"] == {"greenhouse": 1, "workday": 3}
    assert main["meta"]["boards_ok"] == {"greenhouse": 1, "workday": 1}


def test_workday_cross_site_feed_dedupe_and_close_fallback(tmp_path):
    registry = tmp_path / "boards.csv"
    registry.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "KLA,workday,kla/wd1/Search,curated,true,\n"
        "KLA,workday,kla/wd1/UR,extra_site,true,\n"
        "KLA,workday,kla/wd1/AnnArbor,extra_site,true,\n"
        "Boeing,workday,boeing/wd1/External,curated,true,\n",
        encoding="utf-8",
    )

    def wd_row(board: str, req: str, *, company: str = "KLA", title: str = "Software Engineering Intern"):
        _, _, rest = board.partition(":")
        tenant, wd, site = rest.split("/")
        return {
            "id": f"{board}:{req}",
            "company": company,
            "title": title,
            "location": "Milpitas, CA",
            "url": f"https://{tenant}.{wd}.myworkdayjobs.com/{site}/job/Milpitas-CA/SWE_{req}",
            "ats": "workday",
            "ats_published_at": None,
            "ats_updated_at": None,
            "term_guess": None,
            "role_family": "SWE",
            "us_flag": "US",
        }

    ranked = "workday:kla/wd1/search"
    extra_ur = "workday:kla/wd1/ur"
    extra_aa = "workday:kla/wd1/annarbor"
    other_tenant = "workday:boeing/wd1/external"

    state = empty_state()
    # 1. Extra site sees R100 earlier than ranked site; ranked site must still win.
    state = observe(state, "10:00:00", rows=[wd_row(extra_ur, "R100")], board=extra_ur, ats="workday")
    state = observe(state, "11:00:00", rows=[wd_row(ranked, "R100")], board=ranked, ats="workday")
    # 2. Two extra sites see R200 at different times -> earliest first_seen_at wins.
    state = observe(state, "10:30:00", rows=[wd_row(extra_ur, "R100"), wd_row(extra_ur, "R200")], board=extra_ur, ats="workday")
    state = observe(state, "12:00:00", rows=[wd_row(extra_aa, "R200")], board=extra_aa, ats="workday")
    # 3. Two extra sites see R300 at the exact same timestamp -> smaller id wins (annarbor < ur).
    state = observe(
        state,
        "13:00:00",
        rows=[wd_row(extra_ur, "R100"), wd_row(extra_ur, "R200"), wd_row(extra_ur, "R300")],
        board=extra_ur,
        ats="workday",
    )
    state = observe(
        state,
        "13:00:00",
        rows=[wd_row(extra_aa, "R200"), wd_row(extra_aa, "R300")],
        board=extra_aa,
        ats="workday",
    )
    # 4. Different tenant with same requisition key R100 must NOT be deduped.
    state = observe(
        state,
        "11:00:00",
        rows=[wd_row(other_tenant, "R100", company="Boeing")],
        board=other_tenant,
        ats="workday",
    )

    # State keeps every site's record.
    assert f"{ranked}:R100" in state["postings"]
    assert f"{extra_ur}:R100" in state["postings"]

    main, today = build_feeds(
        state, [], generated_at="2026-12-16T14:00:00Z", registry_path=registry
    )
    site = build_site_feed(main, state)

    expected_ids = {
        f"{ranked}:R100",
        f"{extra_ur}:R200",
        f"{extra_aa}:R300",
        f"{other_tenant}:R100",
    }
    assert {r["id"] for r in main["postings"]} == expected_ids
    assert {r["id"] for r in today["postings"]} == expected_ids
    assert {r["id"] for r in site["postings"]} == expected_ids

    # When the shown (ranked) posting closes, the extra_site posting shows in v1.json and site_v1.json.
    assert close_posting(state, f"{ranked}:R100", closed_at="2026-12-17T10:00:00Z")
    main_after, _ = build_feeds(
        state, [], generated_at="2026-12-17T12:00:00Z", registry_path=registry
    )
    site_after = build_site_feed(main_after, state)
    expected_after = {
        f"{extra_ur}:R100",
        f"{extra_ur}:R200",
        f"{extra_aa}:R300",
        f"{other_tenant}:R100",
    }
    assert {r["id"] for r in main_after["postings"]} == expected_after
    assert {r["id"] for r in site_after["postings"]} == expected_after


def _workday_result(rows, **extra):
    return {
        "board": "workday:citi/wd5/2", "ats": "workday", "ok": True, "complete": False, "error": None,
        "requests": 1, "statuses": [200], "postings": rows, **extra,
    }


def _workday_posting(req, board="workday:citi/wd5/2"):
    return {
        "id": f"{board}:{req}", "company": "Citi", "title": "Software Intern", "location": "Tampa, FL",
        "url": f"https://citi.wd5.myworkdayjobs.com/2/job/Tampa/Intern_{req}", "ats": "workday",
        "ats_published_at": None, "ats_updated_at": None, "term_guess": None, "role_family": "SWE", "us_flag": "US",
    }


def test_first_capped_search_does_not_claim_old_postings_are_new():
    state = empty_state()
    sitemap = {"discovery_path": "sitemap", "sitemap_urls": 100}
    search = {"discovery_path": "list", "sitemap_urls": 100, "capped_search": "ok"}
    steps = [
        ("08:00:00", [], sitemap),
        ("08:30:00", [_workday_posting("R1000")], search),
        ("14:30:00", [_workday_posting("R1000"), _workday_posting("R2000")], search),
    ]
    for time, rows, extra in steps:
        state = apply_poll(state, [_workday_result(rows, **extra)], observed_at=f"2026-12-16T{time}Z")
    exact = {pid.rsplit(":", 1)[-1]: rec["first_seen_exact"] for pid, rec in state["postings"].items()}
    assert exact == {"R1000": False, "R2000": True}


def test_dedupe_ignores_the_suffix_workday_adds_on_a_second_site(tmp_path):
    registry = tmp_path / "boards.csv"
    registry.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "Citi,workday,citi/wd5/2,curated,true,\nCiti,workday,citi/wd5/campus,extra_site,true,\n"
    )
    state = empty_state()
    for board, req in (("workday:citi/wd5/2", "2604515"), ("workday:citi/wd5/campus", "2604515-1")):
        row = {**_workday_result([_workday_posting(req, board)]), "board": board}
        state = apply_poll(state, [row], observed_at="2026-12-16T08:00:00Z")
    feed, _ = build_feeds(state, [], generated_at="2026-12-16T09:00:00Z", registry_path=registry)
    assert [row["id"] for row in feed["postings"]] == ["workday:citi/wd5/2:2604515"]
