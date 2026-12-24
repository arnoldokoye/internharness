import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from internharness.poll import (
    AMAZON_LIMIT,
    AMAZON_MAX_PAGES,
    EIGHTFOLD_MAX_PAGES,
    ORACLE_LIMIT,
    ORACLE_MAX_PAGES,
    TIKTOK_LIMIT,
    TIKTOK_MAX_PAGES,
    UKG_LIMIT,
    UKG_MAX_PAGES,
    normalize,
    poll_boards,
)
from internharness.registry import parse_board

FIXTURES = json.loads((Path(__file__).parent / "fixtures" / "keyword_ats_payloads.json").read_text(encoding="utf-8"))
POSTING_FIELDS = {
    "id",
    "company",
    "title",
    "location",
    "url",
    "ats",
    "ats_published_at",
    "ats_updated_at",
    "term_guess",
    "role_family",
    "us_flag",
}


def run_poll(boards, handler, **kwargs):
    return asyncio.run(poll_boards(boards, transport=httpx.MockTransport(handler), **kwargs))


def test_oracle_real_fixture_and_intern_filtering():
    case = FIXTURES["oracle"]
    board = parse_board(*case["board"])
    # Fixture contains non-intern rows (including "International") -> 0 internships kept.
    result, = run_poll([board], lambda _: httpx.Response(200, json=case["payload"]))
    assert result["ok"] is True
    assert result["complete"] is False
    assert result["postings"] == []

    # Add a real-shaped US intern row and a Paris, FR intern row.
    intern_us = {
        "Id": "26019999",
        "Title": "Software Engineering Intern - Summer 2027",
        "PostedDate": "2026-12-24",
        "PrimaryLocation": "Phoenix, AZ, United States",
        "PrimaryLocationCountry": "US",
        "WorkplaceType": "Hybrid",
        "secondaryLocations": [],
    }
    intern_paris = {
        "Id": "26019998",
        "Title": "Data Science Intern",
        "PostedDate": "2026-12-24",
        "PrimaryLocation": "Paris",
        "PrimaryLocationCountry": "FR",
        "WorkplaceType": "Hybrid",
        "secondaryLocations": [],
    }
    intern_remote_us = {
        "Id": "26019997",
        "Title": "Product Management Intern",
        "PostedDate": "2026-12-24",
        "PrimaryLocation": "Remote",
        "PrimaryLocationCountry": "US",
        "WorkplaceType": "Remote",
        "secondaryLocations": [],
    }
    internal_non_intern = {
        "Id": "26019996",
        "Title": "Internal Audit Analyst",
        "PostedDate": "2026-12-24",
        "PrimaryLocation": "Phoenix, AZ, United States",
        "PrimaryLocationCountry": "US",
        "secondaryLocations": [],
    }
    payload = {
        "items": [
            {
                "TotalJobsCount": 4,
                "requisitionList": [intern_us, intern_paris, intern_remote_us, internal_non_intern],
            }
        ]
    }
    result, = run_poll([board], lambda _: httpx.Response(200, json=payload))
    assert result["ok"] is True
    assert result["complete"] is False
    by_id = {p["id"]: p for p in result["postings"]}
    assert set(by_id) == {
        f"{board.key}:26019999",
        f"{board.key}:26019998",
        f"{board.key}:26019997",
    }
    assert by_id[f"{board.key}:26019999"]["us_flag"] == "US"
    assert by_id[f"{board.key}:26019999"]["ats_published_at"] == "2026-12-24"
    assert by_id[f"{board.key}:26019999"]["url"] == (
        "https://egug.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/job/26019999"
    )
    assert by_id[f"{board.key}:26019998"]["us_flag"] == "Non-US"
    assert by_id[f"{board.key}:26019997"]["us_flag"] == "US"
    assert by_id[f"{board.key}:26019997"]["location"] == "Remote, US"
    for p in by_id.values():
        assert set(p) == POSTING_FIELDS


def test_ukg_real_fixture():
    case = FIXTURES["ukg"]
    board = parse_board(*case["board"])
    seen_bodies = []

    def handler(request):
        seen_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json=case["payload"])

    result, = run_poll([board], handler)
    assert result["ok"] is True
    assert result["complete"] is False
    assert seen_bodies[0]["opportunitySearch"]["Top"] == UKG_LIMIT
    assert seen_bodies[0]["opportunitySearch"]["Skip"] == 0
    assert len(result["postings"]) == 2
    by_id = {p["id"]: p for p in result["postings"]}
    swe = by_id[f"{board.key}:da1623df-5176-4008-9b62-c1c59dda63bf"]
    assert set(swe) == POSTING_FIELDS
    assert swe["us_flag"] == "US"
    assert swe["role_family"] == "CS"
    assert swe["term_guess"] == "summer 2027"
    assert swe["url"] == (
        "https://recruiting2.ultipro.com/MEL1001MEL/JobBoard/"
        "d5ffce96-7247-41c4-831b-454b3454c233/OpportunityDetail"
        "?opportunityId=da1623df-5176-4008-9b62-c1c59dda63bf"
    )
    assert swe["ats_published_at"].endswith("Z")

    # Foreign UKG location stays Non-US even if city name is Paris.
    paris_row = {
        "Id": "11111111-1111-1111-1111-111111111111",
        "Title": "Software Engineering Intern",
        "PostedDate": "2026-12-23T12:00:00Z",
        "Locations": [
            {
                "Address": {
                    "City": "Paris",
                    "State": None,
                    "Country": {"Code": "FRA", "Name": "France"},
                }
            }
        ],
    }
    paris_posting = normalize(board, paris_row)
    assert paris_posting["us_flag"] == "Non-US"


def test_eightfold_real_fixture():
    case = FIXTURES["eightfold"]
    board = parse_board(*case["board"])
    result, = run_poll([board], lambda _: httpx.Response(200, json=case["payload"]))
    assert result["ok"] is True
    assert result["complete"] is False
    assert len(result["postings"]) == 2
    first = result["postings"][0]
    assert set(first) == POSTING_FIELDS
    assert first["id"] == f"{board.key}:1970393557049981"
    assert first["url"] == "https://apply.careers.microsoft.com/careers/job/1970393557049981"
    assert first["us_flag"] == "US"
    assert first["location"] == "Redmond, WA, US"
    # Unix seconds (1793201011) must decode to 2026, not 1970.
    assert first["ats_published_at"].startswith("2026-")


def test_amazon_real_fixture_and_inline_description():
    case = FIXTURES["amazon"]
    board = parse_board(*case["board"])
    result, = run_poll([board], lambda _: httpx.Response(200, json=case["payload"]))
    assert result["ok"] is True
    assert result["complete"] is False
    # Only the intern row passes is_internship; the Jr. SDE row is filtered out.
    assert len(result["postings"]) == 1
    posting = result["postings"][0]
    assert set(posting) == POSTING_FIELDS
    assert posting["id"] == "amazon:amazon.jobs:10630537"
    assert posting["url"] == (
        "https://www.amazon.jobs/en/jobs/10630537/"
        "2027-mba-business-developer-summer-intern-corporate-business-development-corpbd"
    )
    assert posting["us_flag"] == "US"
    assert posting["ats_published_at"] == "2026-12-16"
    assert "descriptions" in result
    desc = result["descriptions"][posting["id"]]
    assert "Basic Qualifications" in desc
    assert len(desc) > 40


def test_tiktok_real_fixture_headers_locations_and_description():
    case = FIXTURES["tiktok"]
    board = parse_board(*case["board"])
    seen_headers = []

    def handler(request):
        seen_headers.append(dict(request.headers))
        return httpx.Response(200, json=case["payload"])

    result, = run_poll([board], handler)
    assert result["ok"] is True
    assert result["complete"] is False
    assert seen_headers[0].get("website-path") == "tiktok"
    assert len(result["postings"]) == 3
    by_id = {p["id"]: p for p in result["postings"]}
    assert by_id["tiktok:lifeattiktok.com:7710030288166422789"]["us_flag"] == "US"
    assert by_id["tiktok:lifeattiktok.com:7710030288166422789"]["url"] == (
        "https://lifeattiktok.com/search/7710030288166422789"
    )
    assert by_id["tiktok:lifeattiktok.com:7716478717841738037"]["us_flag"] == "Non-US"
    assert by_id["tiktok:lifeattiktok.com:7709010334280943877"]["us_flag"] == "Non-US"
    assert "descriptions" in result
    assert "Requirements" in result["descriptions"]["tiktok:lifeattiktok.com:7710030288166422789"]


def test_pagination_caps_and_errors():
    # Oracle: cap at ORACLE_MAX_PAGES when total exceeds cap.
    oracle_board = parse_board("Amex", "oracle", "egug.fa.us2.oraclecloud.com/CX_1")
    total_oracle = ORACLE_LIMIT * (ORACLE_MAX_PAGES + 2)

    def oracle_handler(request):
        q = urlsplit(str(request.url)).query
        offset = int(q.split("offset=")[1].split(",")[0])
        rows = [
            {
                "Id": str(1000 + offset + i),
                "Title": "Software Engineering Intern",
                "PostedDate": "2026-12-24",
                "PrimaryLocation": "Phoenix, AZ, United States",
                "PrimaryLocationCountry": "US",
                "secondaryLocations": [],
            }
            for i in range(ORACLE_LIMIT)
        ]
        return httpx.Response(200, json={"items": [{"TotalJobsCount": total_oracle, "requisitionList": rows}]})

    res, = run_poll([oracle_board], oracle_handler)
    assert res["ok"] is True
    assert res["complete"] is False
    assert res["requests"] == ORACLE_MAX_PAGES
    assert len(res["postings"]) == ORACLE_LIMIT * ORACLE_MAX_PAGES

    # Eightfold: dynamic page size = rows returned on first page, capped at EIGHTFOLD_MAX_PAGES.
    ef_board = parse_board("NVIDIA", "eightfold", "nvidia.eightfold.ai/nvidia.com")
    page_size = 5
    total_ef = page_size * (EIGHTFOLD_MAX_PAGES + 3)

    def ef_handler(request):
        start = int(parse_qs(urlsplit(str(request.url)).query)["start"][0])
        rows = [
            {
                "id": 5000 + start + i,
                "name": "Deep Learning Intern",
                "standardizedLocations": ["Santa Clara, CA, US"],
                "postedTs": 1793201011,
                "positionUrl": f"/careers/job/{5000 + start + i}",
            }
            for i in range(page_size)
        ]
        return httpx.Response(200, json={"status": 200, "data": {"count": total_ef, "positions": rows}})

    res, = run_poll([ef_board], ef_handler)
    assert res["ok"] is True
    assert res["complete"] is False
    assert res["requests"] == EIGHTFOLD_MAX_PAGES
    assert len(res["postings"]) == page_size * EIGHTFOLD_MAX_PAGES

    # A total that changes mid-pagination keeps the rows already read.
    calls = 0

    def changing_total_handler(request):
        nonlocal calls
        calls += 1
        start = int(parse_qs(urlsplit(str(request.url)).query)["start"][0])
        count = 12 if calls == 1 else 99
        rows = [
            {
                "id": 6000 + start + i,
                "name": "Software Intern",
                "standardizedLocations": ["Redmond, WA, US"],
                "postedTs": 1793201011,
                "positionUrl": f"/careers/job/{6000 + start + i}",
            }
            for i in range(5)
        ]
        return httpx.Response(200, json={"status": 200, "data": {"count": count, "positions": rows}})

    res, = run_poll([ef_board], changing_total_handler)
    assert res["ok"] is True
    assert res["complete"] is False
    assert len(res["postings"]) == 15

    # A short page on Amazon keeps its rows; an empty first page with a nonzero total fails.
    amz_board = parse_board("Amazon", "amazon", "amazon.jobs")
    short_payload = {
        "hits": AMAZON_LIMIT + 5,
        "jobs": [
            {
                "id_icims": "1",
                "title": "Software Development Engineer Intern",
                "normalized_location": "Seattle, Washington, USA",
                "country_code": "USA",
                "posted_date": "December 16, 2026",
                "job_path": "/en/jobs/1/sde-intern",
            }
        ],
    }
    res, = run_poll([amz_board], lambda _: httpx.Response(200, json=short_payload))
    assert res["ok"] is True
    assert res["complete"] is False
    assert len(res["postings"]) == 1

    res, = run_poll([amz_board], lambda _: httpx.Response(200, json={"hits": 5, "jobs": []}))
    assert res["ok"] is False
    assert "0 rows" in res["error"]

    # TikTok multi-page cap check.
    tt_board = parse_board("TikTok", "tiktok", "lifeattiktok.com")
    total_tt = TIKTOK_LIMIT * (TIKTOK_MAX_PAGES + 1)

    def tt_handler(request):
        body = json.loads(request.content.decode("utf-8"))
        offset = body["offset"]
        rows = [
            {
                "id": str(9000 + offset + i),
                "title": "Software Engineer Intern",
                "recruit_type": {"en_name": "Intern"},
                "city_info": {
                    "en_name": "San Jose",
                    "location_type": 3,
                    "parent": {
                        "en_name": "California",
                        "location_type": 2,
                        "parent": {"en_name": "United States of America", "location_type": 1, "parent": None},
                    },
                },
            }
            for i in range(TIKTOK_LIMIT)
        ]
        return httpx.Response(200, json={"code": 0, "data": {"count": total_tt, "job_post_list": rows}})

    res, = run_poll([tt_board], tt_handler)
    assert res["ok"] is True
    assert res["complete"] is False
    assert res["requests"] == TIKTOK_MAX_PAGES
    assert len(res["postings"]) == TIKTOK_LIMIT * TIKTOK_MAX_PAGES


def test_merge_enrich_feeds_and_closure_rules_for_new_ats(tmp_path):
    from internharness.cli import main as cli_main
    from internharness.enrich import enrich_state
    from internharness.feed import validate_feed
    from internharness.site_feed import validate_site_feed
    from internharness.state import apply_poll, empty_state, load_state

    oracle_board = parse_board("American Express", "oracle", "egug.fa.us2.oraclecloud.com/CX_1")
    ukg_board = parse_board(*FIXTURES["ukg"]["board"])
    ef_board = parse_board(*FIXTURES["eightfold"]["board"])
    amz_board = parse_board(*FIXTURES["amazon"]["board"])
    tt_board = parse_board(*FIXTURES["tiktok"]["board"])

    oracle_payload = {
        "items": [
            {
                "TotalJobsCount": 2,
                "requisitionList": [
                    {
                        "Id": "26019999",
                        "Title": "Software Engineering Intern - Summer 2027",
                        "PostedDate": "2026-12-24",
                        "PrimaryLocation": "Phoenix, AZ, United States",
                        "PrimaryLocationCountry": "US",
                        "secondaryLocations": [],
                    },
                    {
                        "Id": "26019998",
                        "Title": "Software Engineering Intern - Paris",
                        "PostedDate": "2026-12-24",
                        "PrimaryLocation": "Paris",
                        "PrimaryLocationCountry": "FR",
                        "secondaryLocations": [],
                    },
                ],
            }
        ]
    }
    payload_by_host = {
        "egug.fa.us2.oraclecloud.com": oracle_payload,
        "recruiting2.ultipro.com": FIXTURES["ukg"]["payload"],
        "apply.careers.microsoft.com": FIXTURES["eightfold"]["payload"],
        "www.amazon.jobs": FIXTURES["amazon"]["payload"],
        "api.lifeattiktok.com": FIXTURES["tiktok"]["payload"],
    }
    results = run_poll(
        [oracle_board, ukg_board, ef_board, amz_board, tt_board],
        lambda req: httpx.Response(200, json=payload_by_host[req.url.host]),
    )
    assert all(r["ok"] and r["complete"] is False for r in results)

    shard_path = tmp_path / "fast.json"
    shard_path.write_text(
        json.dumps({"schema_version": 1, "observed_at": "2026-12-24T12:00:00Z", "results": results}),
        encoding="utf-8",
    )
    state_path = tmp_path / "state.json"
    feed_dir = tmp_path / "feed"
    rc = cli_main(["merge", str(shard_path), "--state", str(state_path), "--feed-dir", str(feed_dir)])
    assert rc == 0

    main_feed = json.loads((feed_dir / "v1.json").read_text(encoding="utf-8"))
    site_feed = json.loads((feed_dir / "site_v1.json").read_text(encoding="utf-8"))
    assert validate_feed(main_feed)
    assert validate_site_feed(site_feed)
    # Foreign postings (Paris, Bangkok, Toronto) must stay out of site_v1.json.
    site_ids = {row["id"] for row in site_feed["postings"]}
    assert f"{oracle_board.key}:26019999" in site_ids
    assert f"{oracle_board.key}:26019998" not in site_ids
    assert "tiktok:lifeattiktok.com:7716478717841738037" not in site_ids
    assert "tiktok:lifeattiktok.com:7709010334280943877" not in site_ids

    # Enrich must tag Amazon & TikTok from listing descriptions (0 HTTP requests)
    # and leave Oracle/UKG/Eightfold pending without crashing or retrying.
    state = load_state(state_path)
    def fail_if_called(request):
        raise AssertionError(f"unexpected HTTP request during enrich: {request.url}")

    enriched_state, cache, stats = asyncio.run(
        enrich_state(
            state,
            {},
            observed_at="2026-12-24T12:05:00Z",
            transport=httpx.MockTransport(fail_if_called),
        )
    )
    assert stats["requests"] == 0
    assert stats["errors"] == 0
    assert stats["backlog_remaining"] == 0
    amz_pid = "amazon:amazon.jobs:10630537"
    tt_pid = "tiktok:lifeattiktok.com:7710030288166422789"
    assert enriched_state["postings"][amz_pid]["tag_status"] == "rules"
    assert "inline_description" not in enriched_state["postings"][amz_pid]
    assert amz_pid in cache
    assert enriched_state["postings"][tt_pid]["tag_status"] == "rules"
    assert "inline_description" not in enriched_state["postings"][tt_pid]
    assert tt_pid in cache
    assert enriched_state["postings"][f"{oracle_board.key}:26019999"]["tag_status"] == "pending"
    assert enriched_state["postings"][f"{ef_board.key}:1970393557049981"]["tag_status"] == "pending"

    # Failed, skipped, or partial (complete=False) polls must never close postings immediately.
    # 1) Failed poll:
    after_fail = apply_poll(
        enriched_state,
        [{"board": oracle_board.key, "ats": "oracle", "ok": False, "complete": False, "postings": [], "requests": 1}],
        observed_at="2026-12-25T12:00:00Z",
    )
    assert after_fail["postings"][f"{oracle_board.key}:26019999"]["closed_at"] is None

    # 2) Skipped board (not in results):
    after_skip = apply_poll(after_fail, [], observed_at="2026-12-26T12:00:00Z")
    assert after_skip["postings"][f"{oracle_board.key}:26019999"]["closed_at"] is None

    # 3) Partial/keyword poll where posting drops out (complete=False) on day 1 and day 2:
    after_drop_1 = apply_poll(
        after_skip,
        [{"board": oracle_board.key, "ats": "oracle", "ok": True, "complete": False, "postings": [], "requests": 1}],
        observed_at="2026-12-27T12:00:00Z",
    )
    after_drop_2 = apply_poll(
        after_drop_1,
        [{"board": oracle_board.key, "ats": "oracle", "ok": True, "complete": False, "postings": [], "requests": 1}],
        observed_at="2026-12-28T12:00:00Z",
    )
    assert after_drop_2["postings"][f"{oracle_board.key}:26019999"]["closed_at"] is None
    assert after_drop_2["postings"][f"{oracle_board.key}:26019999"]["missing_count"] == 0

    # 4) After 21 days unseen (2026-12-24 -> 2027-01-14), the 21-day stale rule closes it.
    after_21d = apply_poll(
        after_drop_2,
        [{"board": oracle_board.key, "ats": "oracle", "ok": True, "complete": False, "postings": [], "requests": 1}],
        observed_at="2027-01-14T12:00:00Z",
    )
    assert after_21d["postings"][f"{oracle_board.key}:26019999"]["closed_at"] == "2027-01-14T12:00:00Z"


def test_consumers_history_apply_export_and_workflow():
    from internharness.agent.apply import KNOWN_ATS, detect_ats
    from internharness.history import map_url_to_posting_id
    from tools.export_boards import Candidate, fetch_company_names

    # history URL mapping
    assert map_url_to_posting_id(
        "https://egug.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/job/26019999"
    ) == ("oracle", "oracle:egug.fa.us2.oraclecloud.com/cx_1:26019999")
    assert map_url_to_posting_id(
        "https://recruiting2.ultipro.com/MEL1001MEL/JobBoard/d5ffce96-7247-41c4-831b-454b3454c233/"
        "OpportunityDetail?opportunityId=da1623df-5176-4008-9b62-c1c59dda63bf"
    ) == (
        "ukg",
        "ukg:recruiting2.ultipro.com/mel1001mel/d5ffce96-7247-41c4-831b-454b3454c233:da1623df-5176-4008-9b62-c1c59dda63bf",
    )
    assert map_url_to_posting_id(
        "https://apply.careers.microsoft.com/careers/job/1970393557049981"
    ) == ("eightfold", None)
    assert map_url_to_posting_id(
        "https://www.amazon.jobs/en/jobs/10630537/2027-mba-intern"
    ) == ("amazon", "amazon:amazon.jobs:10630537")
    assert map_url_to_posting_id(
        "https://lifeattiktok.com/search/7710030288166422789"
    ) == ("tiktok", "tiktok:lifeattiktok.com:7710030288166422789")

    # apply.detect_ats
    for ats in ("oracle", "ukg", "eightfold", "amazon", "tiktok"):
        assert ats in KNOWN_ATS
    assert detect_ats({"url": "https://egug.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/job/1"}) == "oracle"
    assert detect_ats({"url": "https://vaneck.rec.pro.ukg.net/VAN1502VEAC/JobBoard/x/OpportunityDetail?opportunityId=1"}) == "ukg"
    assert detect_ats({"url": "https://nvidia.eightfold.ai/careers/job/1"}) == "eightfold"
    assert detect_ats({"url": "https://apply.careers.microsoft.com/careers/job/1"}) == "eightfold"
    assert detect_ats({"url": "https://www.amazon.jobs/en/jobs/1/intern"}) == "amazon"
    assert detect_ats({"url": "https://lifeattiktok.com/search/1"}) == "tiktok"

    # export_boards safely resolves names from DB without HTTP for the five new ATS
    cands = [
        Candidate(parse_board("Amex", "oracle", "egug.fa.us2.oraclecloud.com/CX_1"), "egug.fa.us2.oraclecloud.com/CX_1", "American Express", 5, 2),
        Candidate(parse_board("Amazon", "amazon", "amazon.jobs"), "amazon.jobs", "Amazon", 10, 5),
        Candidate(parse_board("TikTok", "tiktok", "lifeattiktok.com"), "lifeattiktok.com", "TikTok", 10, 5),
    ]
    names, skips = asyncio.run(fetch_company_names(cands))
    assert names["oracle:egug.fa.us2.oraclecloud.com/cx_1"] == "American Express"
    assert names["amazon:amazon.jobs"] == "Amazon"
    assert names["tiktok:lifeattiktok.com"] == "TikTok"
    assert not skips

    # workflow fast poll includes all five systems
    poll_yml = (Path(__file__).resolve().parents[1] / ".github" / "workflows" / "poll.yml").read_text(encoding="utf-8")
    for ats in ("oracle", "ukg", "eightfold", "amazon", "tiktok"):
        assert f" {ats}" in poll_yml




def test_tiktok_posting_date_comes_from_the_job_id():
    board = parse_board("TikTok", "tiktok", "lifeattiktok.com")

    def published(job_id, **extra):
        row = {"id": job_id, "title": "Software Engineer Intern", "city_info": {"en_name": "San Jose"}, **extra}
        return normalize(board, row)["ats_published_at"]

    assert published("7710030288166422789").startswith("2026-11-19")
    assert published("7710030288166422789", publish_time=1793201011).startswith("2026-10-28")
    assert published("12345") is None
    assert published("9999999999999999999") is None
