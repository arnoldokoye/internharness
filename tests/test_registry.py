from collections import Counter
from dataclasses import replace

import pytest

from internharness.registry import (
    ROTATE_SLOTS,
    ROTATE_SLOT_SECONDS,
    load_registry,
    rotate_slot,
    select_boards,
    shard_index,
)


def test_workday_shards_cover_every_tenant_once():
    boards = load_registry()
    workday = [board for board in boards if board.ats == "workday"]
    assert len(workday) == len({board.token.lower() for board in workday})
    assert len(workday) >= 1543
    assert sum(board.priority for board in workday) == 32
    fast_counts = Counter(board.ats for board in boards if board.ats != "workday")
    minimums = {
        "greenhouse": 777, "lever": 339, "ashby": 699, "smartrecruiters": 92, "workable": 79,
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

    # Every-run and Workday boards appear in all 12 slots.
    assert seen_counts["greenhouse:every-gh"] == ROTATE_SLOTS
    assert seen_counts["lever:every-blank"] == ROTATE_SLOTS
    assert seen_counts["workday:wdco/wd5/careers"] == ROTATE_SLOTS
    # Every rotating board appears in exactly 1 of the 12 slots.
    for i in range(40):
        key = f"ashby:rot-{i}"
        assert seen_counts[key] == 1
        board = next(b for b in boards if b.key == key)
        assert 0 <= rotate_slot(board) < ROTATE_SLOTS
