from collections import Counter
from dataclasses import replace

import pytest

from internharness.registry import (
    ATS,
    ROTATE_SLOTS,
    ROTATE_SLOT_SECONDS,
    load_registry,
    parse_board,
    rotate_slot,
    select_boards,
    shard_index,
)


def test_workday_shards_cover_every_tenant_once():
    boards = load_registry()
    workday = [board for board in boards if board.ats == "workday"]
    ranked = [board for board in workday if not board.extra_site]
    assert len(ranked) == len({board.token.lower() for board in ranked})
    assert len(ranked) >= 1543
    assert sum(board.priority for board in ranked) == 32
    assert len({board.key for board in workday}) == len(workday)
    fast_counts = Counter(board.ats for board in boards if board.ats != "workday")
    minimums = {
        "greenhouse": 777, "lever": 339, "ashby": 699, "smartrecruiters": 92, "workable": 79,
        "oracle": 134, "ukg": 76, "eightfold": 7, "amazon": 1, "tiktok": 1,
    }
    assert set(fast_counts) == set(minimums)
    for ats, minimum in minimums.items():
        assert fast_counts[ats] >= minimum
    selected = [
        board for index in range(8)
        for board in select_boards(boards, providers=["workday"], shard=index, total=8)
    ]
    assert Counter(board.key for board in selected) == Counter(board.key for board in workday)


def test_workday_hash_is_stable_across_site_changes():
    adobe = next(board for board in load_registry() if board.key == "workday:adobe/wd5/external_experienced")
    assert adobe.priority
    assert shard_index(adobe, 8) == 4
    assert shard_index(replace(adobe, token="ADOBE", wd="wd1", site="new"), 8) == 4


def test_poll_column_parsing_and_invariants(tmp_path):
    no_col = tmp_path / "no_col.csv"
    no_col.write_text(
        "company,ats,token/tenant+site,source,verified_ok\n"
        "Acme,greenhouse,acme,curated,true\n"
        "Beta,lever,beta,curated,true\n",
        encoding="utf-8",
    )
    loaded_no_col = load_registry(no_col)
    assert [b.poll for b in loaded_no_col] == ["every", "every"]

    with_col = tmp_path / "with_col.csv"
    with_col.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "Acme,greenhouse,acme,curated,true,\n"
        "Beta,lever,beta,curated,true,every\n"
        "Gamma,ashby,gamma,board_universe,true,rotate\n"
        "Delta,workday,delta/wd5/careers,board_universe,true,rotate\n",
        encoding="utf-8",
    )
    boards = load_registry(with_col)
    by_key = {b.key: b for b in boards}
    assert by_key["greenhouse:acme"].poll == "every"
    assert by_key["lever:beta"].poll == "every"
    assert by_key["ashby:gamma"].poll == "rotate"
    # Workday ignores the poll column.
    assert by_key["workday:delta/wd5/careers"].poll == "every"

    # poll does not affect key, sorting, or sharding.
    gamma = by_key["ashby:gamma"]
    gamma_every = replace(gamma, poll="every")
    assert gamma.key == gamma_every.key
    assert shard_index(gamma, 8) == shard_index(gamma_every, 8)
    assert [b.key for b in boards] == sorted(b.key for b in boards)


def test_invalid_poll_column_values_rejected(tmp_path):
    bad = tmp_path / "bad.csv"
    bad.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "Acme,greenhouse,acme,curated,true,hourly\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="invalid board registry row"):
        load_registry(bad)

    truncated = tmp_path / "truncated.csv"
    truncated.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        "Acme,greenhouse,acme,curated,true\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="invalid board registry row"):
        load_registry(truncated)


def test_rotate_slot_selection_covers_rotating_boards_once_per_cycle(tmp_path):
    rows = [
        "company,ats,token/tenant+site,source,verified_ok,poll",
        "EveryGH,greenhouse,every-gh,curated,true,every",
        "EveryBlank,lever,every-blank,curated,true,",
        "WorkdayCo,workday,wdco/wd5/careers,curated,true,rotate",
    ]
    for i in range(40):
        rows.append(f"Rot{i},ashby,rot-{i},board_universe,true,rotate")
    csv_path = tmp_path / "boards.csv"
    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    boards = load_registry(csv_path)

    # Without --rotate, every board is selected.
    assert len(select_boards(boards, rotate=False)) == len(boards)

    base_epoch = 1_700_000_000
    seen_counts: Counter[str] = Counter()
    for step in range(ROTATE_SLOTS):
        selected = select_boards(
            boards,
            rotate=True,
            now_epoch=base_epoch + step * ROTATE_SLOT_SECONDS,
        )
        for board in selected:
            seen_counts[board.key] += 1

    # Every-run and Workday boards appear in every slot.
    assert seen_counts["greenhouse:every-gh"] == ROTATE_SLOTS
    assert seen_counts["lever:every-blank"] == ROTATE_SLOTS
    assert seen_counts["workday:wdco/wd5/careers"] == ROTATE_SLOTS
    # Every rotating board appears in exactly one slot.
    for i in range(40):
        key = f"ashby:rot-{i}"
        assert seen_counts[key] == 1
        board = next(b for b in boards if b.key == key)
        assert 0 <= rotate_slot(board) < ROTATE_SLOTS


def test_workday_extra_site_loading_and_same_shard(tmp_path):
    csv_path = tmp_path / "boards.csv"
    csv_path.write_text(
        "company,ats,token/tenant+site,source,verified_ok,poll\n"
        # Ranked site is unverified, extra_site is verified -> extra_site must NOT replace ranked site.
        "KLA,workday,kla/wd1/Search,curated,,\n"
        "KLA,workday,kla/wd1/UR,extra_site,true,\n"
        "KLA,workday,kla/wd1/AnnArbor,extra_site|curated,true,\n"
        # Unverified extra_site is not loaded.
        "KLA,workday,kla/wd1/Hidden,extra_site,false,\n"
        "KLA,workday,kla/wd1/Blank,extra_site,,\n"
        # Duplicate key as ranked site -> ranked site wins, no duplicate.
        "Salesforce,workday,salesforce/wd12/External_Career_Site,curated,true,\n"
        "Salesforce,workday,salesforce/wd12/External_Career_Site,extra_site,true,\n"
        "Salesforce,workday,salesforce/wd12/Futureforce_Internships,extra_site,true,\n",
        encoding="utf-8",
    )
    boards = load_registry(csv_path)
    by_key = {b.key: b for b in boards}

    assert set(by_key) == {
        "workday:kla/wd1/search",
        "workday:kla/wd1/ur",
        "workday:kla/wd1/annarbor",
        "workday:salesforce/wd12/external_career_site",
        "workday:salesforce/wd12/futureforce_internships",
    }
    assert by_key["workday:kla/wd1/search"].extra_site is False
    assert by_key["workday:kla/wd1/ur"].extra_site is True
    assert by_key["workday:kla/wd1/annarbor"].extra_site is True
    assert by_key["workday:salesforce/wd12/external_career_site"].extra_site is False
    assert by_key["workday:salesforce/wd12/futureforce_internships"].extra_site is True

    # All sites of a tenant stay in the same shard.
    kla_shards = {shard_index(by_key[k], 8) for k in by_key if k.startswith("workday:kla/")}
    sf_shards = {shard_index(by_key[k], 8) for k in by_key if k.startswith("workday:salesforce/")}
    assert len(kla_shards) == 1
    assert len(sf_shards) == 1

    kla_shard = next(iter(kla_shards))
    selected = select_boards(boards, providers=["workday"], shard=kla_shard, total=8)
    selected_kla = {b.key for b in selected if b.token.lower() == "kla"}
    assert selected_kla == {
        "workday:kla/wd1/search",
        "workday:kla/wd1/ur",
        "workday:kla/wd1/annarbor",
    }


def test_five_new_ats_parsing_keys_and_requests():
    for ats in ("oracle", "ukg", "eightfold", "amazon", "tiktok"):
        assert ats in ATS

    oracle = parse_board("Amex", "oracle", "EGUG.FA.US2.oraclecloud.com/CX_1")
    assert oracle.key == "oracle:egug.fa.us2.oraclecloud.com/cx_1"
    assert oracle.key.count(":") == 1
    method, url, body = oracle.request(offset=25)
    assert method == "GET"
    assert body is None
    assert oracle.request_headers() is None
    assert url.startswith("https://egug.fa.us2.oraclecloud.com/hcmRestApi/resources/latest/recruitingCEJobRequisitions?")
    assert "siteNumber=CX_1,limit=25,offset=25" in url

    ukg = parse_board(
        "Melaleuca",
        "ukg",
        "recruiting2.ultipro.com/MEL1001MEL/D5FFCE96-7247-41C4-831B-454B3454C233",
    )
    assert ukg.key == "ukg:recruiting2.ultipro.com/mel1001mel/d5ffce96-7247-41c4-831b-454b3454c233"
    assert ukg.key.count(":") == 1
    method, url, body = ukg.request(offset=50)
    assert method == "POST"
    assert url == "https://recruiting2.ultipro.com/MEL1001MEL/JobBoard/d5ffce96-7247-41c4-831b-454b3454c233/JobBoardView/LoadSearchResults"
    assert body["opportunitySearch"]["Top"] == 50
    assert body["opportunitySearch"]["Skip"] == 50
    assert body["opportunitySearch"]["QueryString"] == "intern"

    ukg_net = parse_board(
        "VanEck",
        "ukg",
        "vaneck.rec.pro.ukg.net/VAN1502VEAC/9158c56d-61c9-447f-98b1-4ba0b04ca31d",
    )
    assert ukg_net.key == "ukg:vaneck.rec.pro.ukg.net/van1502veac/9158c56d-61c9-447f-98b1-4ba0b04ca31d"

    ef = parse_board("NVIDIA", "eightfold", "nvidia.eightfold.ai/nvidia.com")
    assert ef.key == "eightfold:nvidia.eightfold.ai/nvidia.com"
    method, url, body = ef.request(offset=10)
    assert method == "GET"
    assert body is None
    assert url == "https://nvidia.eightfold.ai/api/pcsx/search?domain=nvidia.com&query=intern&location=United%20States&start=10"

    ms = parse_board("Microsoft", "eightfold", "apply.careers.microsoft.com/microsoft.com")
    assert ms.key == "eightfold:apply.careers.microsoft.com/microsoft.com"
    nf = parse_board("Netflix", "eightfold", "explore.jobs.netflix.net/netflix.com")
    assert nf.key == "eightfold:explore.jobs.netflix.net/netflix.com"

    amz = parse_board("Amazon", "amazon", "amazon.jobs")
    assert amz.key == "amazon:amazon.jobs"
    method, url, body = amz.request(offset=100)
    assert method == "GET"
    assert body is None
    assert url == "https://www.amazon.jobs/en/search.json?base_query=intern&country=USA&result_limit=100&offset=100&sort=recent"

    tt = parse_board("TikTok", "tiktok", "lifeattiktok.com")
    assert tt.key == "tiktok:lifeattiktok.com"
    method, url, body = tt.request(offset=100)
    assert method == "POST"
    assert url == "https://api.lifeattiktok.com/api/v1/public/supplier/search/job/posts"
    assert tt.request_headers() == {"website-path": "tiktok"}
    assert body["recruitment_id_list"] == ["202"]
    assert body["keyword"] == "intern"
    assert body["limit"] == 100
    assert body["offset"] == 100


@pytest.mark.parametrize(
    ("ats", "bad_identifier"),
    [
        ("oracle", "oraclecloud.com/CX_1"),
        ("oracle", "eviloraclecloud.com/CX_1"),
        ("oracle", "egug.fa.us2.oraclecloud.com.evil.com/CX_1"),
        ("oracle", "user@egug.fa.us2.oraclecloud.com/CX_1"),
        ("oracle", "egug.fa.us2.oraclecloud.com:443/CX_1"),
        ("oracle", "egug.fa.us2.oraclecloud.com/CX_1;foo=bar"),
        ("oracle", "egug.fa.us2.oraclecloud.com"),
        ("ukg", "evil.ultipro.com/TENANT/d5ffce96-7247-41c4-831b-454b3454c233"),
        ("ukg", "recruiting2.ultipro.com.evil.com/TENANT/d5ffce96-7247-41c4-831b-454b3454c233"),
        ("ukg", "rec.pro.ukg.net/TENANT/d5ffce96-7247-41c4-831b-454b3454c233"),
        ("ukg", "a.b.rec.pro.ukg.net/TENANT/d5ffce96-7247-41c4-831b-454b3454c233"),
        ("ukg", "recruiting2.ultipro.com/TENANT/not-a-uuid"),
        ("ukg", "recruiting2.ultipro.com/TENANT"),
        ("eightfold", "eightfold.ai/nvidia.com"),
        ("eightfold", "evil.com/nvidia.com"),
        ("eightfold", "nvidia.eightfold.ai.evil.com/nvidia.com"),
        ("eightfold", "careers.microsoft.com/microsoft.com"),
        ("eightfold", "nvidia.eightfold.ai/bad..domain"),
        ("eightfold", "nvidia.eightfold.ai"),
        ("amazon", "www.amazon.jobs"),
        ("amazon", "amazon.jobs.evil.com"),
        ("amazon", "amazon"),
        ("tiktok", "api.lifeattiktok.com"),
        ("tiktok", "lifeattiktok.com/tiktok"),
        ("tiktok", "tiktok"),
    ],
)
def test_five_new_ats_reject_bad_hosts_and_tokens(ats, bad_identifier):
    with pytest.raises(ValueError):
        parse_board("TestCo", ats, bad_identifier)


def test_old_boards_csv_without_new_ats_still_loads(tmp_path):
    old_csv = tmp_path / "boards.csv"
    old_csv.write_text(
        "company,ats,token/tenant+site,source,verified_ok\n"
        "Acme,greenhouse,acme,curated,true\n"
        "Beta,workday,beta/wd5/careers,curated,true\n",
        encoding="utf-8",
    )
    boards = load_registry(old_csv)
    assert [b.key for b in boards] == ["greenhouse:acme", "workday:beta/wd5/careers"]
