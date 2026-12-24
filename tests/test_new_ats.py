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

    # Total changes mid-pagination -> PollError (ok=False, postings=[]).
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
    assert res["ok"] is False
    assert res["complete"] is False
    assert res["postings"] == []
    assert "total changed" in res["error"]

    # Short page on Amazon -> PollError (ok=False).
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
    assert res["ok"] is False
    assert "incomplete page" in res["error"]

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
