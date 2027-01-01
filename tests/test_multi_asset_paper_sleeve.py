"""Offline tests for the multi-asset paper ledger."""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import allocation_study as study
import multi_asset_paper_sleeve as sleeve

START = "2027-02-10"


@pytest.fixture
def closes():
    rng = np.random.default_rng(3)
    idx = pd.bdate_range(START, periods=300)
    steps = rng.normal(0.0003, [0.012, 0.001, 0.01], (300, 3))
    return pd.DataFrame(100 * np.exp(steps.cumsum(0)), index=idx,
                        columns=["csi300", "bond", "gold"])


@pytest.fixture
def run(closes, monkeypatch, tmp_path):
    """Run main() as if the provider had data up to `upto` and the calendar `expected`."""
    monkeypatch.setenv("TUSHARE_TOKEN", "x")
    monkeypatch.setattr(sleeve, "LEDGER", tmp_path / "ledger.jsonl")

    def go(upto, expected=None, data=closes, argv=()):
        day = lambda i: closes.index[i].strftime("%Y%m%d")
        monkeypatch.setattr(sleeve, "latest_expected_session", lambda _: day(expected or upto))
        monkeypatch.setattr(sleeve, "fetch", lambda a, b: data.iloc[:upto + 1])
        monkeypatch.setattr(sys, "argv", ["sleeve", *argv])
        return sleeve.main()
    return go


def test_matches_the_study_engine(closes):
    rows = sleeve.build_rows(closes, START)
    rets = closes.pct_change().iloc[1:]
    for name in rets:
        rets[name] -= study.FEES[name] / study.YEAR
    rets["cash"] = study.CASH / study.YEAR
    expected = study.portfolio(rets, study.EQUAL)
    np.testing.assert_allclose([r["net_return"] for r in rows[1:]], expected, atol=1e-8)
    assert sum(r["rebalanced"] for r in rows) == 5  # Apr, Jul, Oct, Jan, Apr


def test_first_run_records_only_inception_then_appends(run):
    assert run(50) == 0
    rows = sleeve.read_ledger()
    assert [r["record_origin"] for r in rows] == ["INCEPTION"]
    assert rows[0]["paper_equity"] == 1 and rows[0]["net_return"] == 0
    first = sleeve.LEDGER.read_text()
    assert run(53) == 0
    assert [r["record_origin"] for r in sleeve.read_ledger()[1:]] == ["FORWARD_PAPER"] * 3
    assert sleeve.LEDGER.read_text().startswith(first)
    before = sleeve.LEDGER.read_text()
    assert run(53) == 0
    assert sleeve.LEDGER.read_text() == before


def test_restated_close_is_refused(run, closes):
    run(50)
    run(53)
    before = sleeve.LEDGER.read_text()
    changed = closes.copy()
    changed.iloc[52, 0] *= 1.01
    assert run(55, data=changed) == 3
    assert sleeve.LEDGER.read_text() == before


def test_edited_ledger_is_refused(run):
    run(50)
    run(53)
    rows = sleeve.read_ledger()
    rows[2]["paper_equity"] += 0.1
    sleeve.LEDGER.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert run(54) == 3


def test_stale_data_fails_and_never_sets_inception(run):
    assert run(50, expected=51) == 1
    assert not sleeve.LEDGER.exists()
    run(50)
    assert run(51, expected=52) == 1
    assert len(sleeve.read_ledger()) == 2


def test_status_does_not_write(run):
    assert run(50, argv=["--status"]) == 0
    assert not sleeve.LEDGER.exists()


def test_align_carries_a_skipped_gold_day_but_not_a_late_one():
    days = ["20270104", "20270105", "20270106"]
    full = pd.Series([1.0, 2.0, 3.0], index=days)
    skipped = sleeve.align({"csi300": full, "bond": full, "gold": full.drop("20270105")})
    assert skipped["gold"].tolist() == [1.0, 1.0, 3.0]
    late = sleeve.align({"csi300": full, "bond": full, "gold": full.iloc[:2]})
    assert len(late) == 2
    with pytest.raises(sleeve.ProviderError):
        sleeve.align({"csi300": full, "bond": full.drop("20270105"), "gold": full})
