"""Mechanics of scripts/allocation_study.py, on synthetic returns only."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import allocation_study as st


@pytest.fixture
def rets():
    rng = np.random.default_rng(1)
    idx = pd.bdate_range("2015-01-05", periods=900)
    df = pd.DataFrame(rng.normal(0.0003, [0.015, 0.009, 0.001], (900, 3)), index=idx,
                      columns=["csi300", "gold", "bond"])
    df["cash"] = st.CASH / st.YEAR
    return df


def naive(rets, weights, bps):
    names, target = list(weights), np.array(list(weights.values()))
    hold, prev, out = target.copy(), 1.0, []
    for i, day in enumerate(rets.index):
        hold = hold * (1 + rets[names].iloc[i].to_numpy())
        new_quarter = i > 0 and day.to_period("Q") != rets.index[i - 1].to_period("Q")
        if new_quarter and i < len(rets) - 1:
            total = hold.sum()
            total -= np.abs(hold - target * total).sum() * bps / 1e4
            hold = target * total
        out.append(hold.sum() / prev - 1)
        prev = hold.sum()
    return np.array(out)


def test_portfolio_matches_day_by_day_ledger(rets):
    got = st.portfolio(rets, st.EQUAL, side_bps=20)
    np.testing.assert_allclose(got, naive(rets, st.EQUAL, 20), atol=1e-12)


def test_costs_reduce_return_and_single_asset_is_unchanged(rets):
    assert (1 + st.portfolio(rets, st.EQUAL, side_bps=50)).prod() < (
        1 + st.portfolio(rets, st.EQUAL, side_bps=0)).prod()
    np.testing.assert_allclose(st.portfolio(rets, {"csi300": 1.0}), rets["csi300"], atol=1e-12)


def test_rotation_has_no_lookahead(rets):
    cut = 600
    changed = rets.copy()
    changed.iloc[cut:, :3] = -changed.iloc[cut:, :3] * 3
    a, b = st.rotation(rets), st.rotation(changed)
    np.testing.assert_array_equal(a.iloc[:cut], b.iloc[:cut])


def test_rotation_follows_a_persistent_winner(rets):
    rets = rets.copy()
    rets[["csi300", "bond"]] = -0.001
    rets["gold"] = 0.002
    r = st.rotation(rets)
    assert np.allclose(r.iloc[200:], 0.002)
    assert np.allclose(r.iloc[:100], st.CASH / st.YEAR)
    assert (r < st.CASH / st.YEAR - 1e-9).sum() == 1  # exactly one switch was charged


def test_bootstrap_identical_and_better_series(rets):
    a = rets["csi300"]
    same = st.bootstrap(a, a)
    assert same["lo"] == same["hi"] == 0
    assert st.bootstrap(a + 0.003, a)["lo"] > 0


def test_capm_recovers_beta_and_alpha(rets):
    x = rets["csi300"]
    r = st.capm(0.5 * (x - st.CASH / st.YEAR) + st.CASH / st.YEAR + 0.0001, x)
    assert r["beta"] == pytest.approx(0.5)
    assert r["alpha"] == pytest.approx(0.0001 * st.YEAR)


def test_drawdown_counts_a_first_day_loss():
    assert st.max_drawdown([-0.1, 0.05]) == pytest.approx(-0.1)


def test_verdict_rules():
    keys = list("123456")
    assert st.verdict(dict(zip(keys, [True] * 6))) == "CONFIRMED"
    assert st.verdict(dict(zip(keys, [True] * 5 + [False]))) == "PASS_UNCONFIRMED"
    assert st.verdict(dict(zip(keys, [True] * 4 + [False, True]))) == "FAIL"
