#!/usr/bin/env python3
"""Dividend low-vol (D) and fixed-weight multi-asset (G) study.

Rules: docs/research/2027-01-01-prereg-dividend-lowvol-multi-asset.md
  python scripts/allocation_study.py fetch   # needs TUSHARE_TOKEN; freezes inputs once
  python scripts/allocation_study.py run     # offline, reads the frozen inputs
"""
from __future__ import annotations

import hashlib
import itertools
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
INPUTS = ROOT / "outputs" / "paper_lab" / "allocation_inputs"
RESULT = ROOT / "outputs" / "paper_lab" / "allocation_study_analysis.json"
END = "20261231"
YEAR = 243.0
CASH = 0.018
SEED = 20270101
DRAWS = 10_000
BLOCK = 120
LAUNCH = pd.Timestamp("2013-12-19")

INDEXES = {"lowvol": "H20269.CSI", "csi300": "H00300.CSI", "dividend": "H00922.CSI",
           "bond": "000012.SH", "chinext": "399006.SZ"}
ETFS = {"etf_lowvol": "512890.SH", "etf_csi300": "510300.SH", "etf_gold": "518880.SH",
        "etf_bond": "511010.SH", "etf_cash": "511880.SH"}
FEES = {"lowvol": 0.006, "csi300": 0.002, "dividend": 0.006, "bond": 0.002, "gold": 0.006}
EQUAL = {"csi300": 0.25, "gold": 0.25, "bond": 0.25, "cash": 0.25}


# ---------------------------------------------------------------- data

def _token() -> str:
    token = os.environ.get("TUSHARE_TOKEN", "").strip()
    if not token:
        raise SystemExit("TUSHARE_TOKEN not set")
    return token


def _call(api: str, params: dict, fields: str) -> pd.DataFrame:
    body = json.dumps({"api_name": api, "token": _token(), "params": params,
                       "fields": fields}).encode()
    for attempt in range(3):
        try:
            req = urllib.request.Request("https://api.tushare.pro", data=body,
                                         headers={"Content-Type": "application/json"})
            reply = json.loads(urllib.request.urlopen(req, timeout=60).read())
            break
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2)
    if reply["code"] != 0:
        raise RuntimeError(f"{api} {params}: {reply['msg']}")
    return pd.DataFrame(reply["data"]["items"], columns=reply["data"]["fields"])


def _windows() -> list[tuple[str, str]]:
    """Four-year requests stay under every provider row cap."""
    return [(f"{y}0101", min(f"{y + 3}1231", END)) for y in range(2004, 2027, 4)]


def _series(api: str, code: str, fields: str) -> pd.DataFrame:
    parts = [_call(api, {"ts_code": code, "start_date": a, "end_date": b}, fields)
             for a, b in _windows()]
    df = pd.concat([p for p in parts if len(p)], ignore_index=True)
    if df["trade_date"].duplicated().any():
        raise RuntimeError(f"{code}: duplicate dates")
    return df.sort_values("trade_date").reset_index(drop=True)


def _fetch_one(name: str) -> tuple[str, str, pd.DataFrame]:
    if name == "gold":
        return name, "Au99.99", _series("sge_daily", "Au99.99", "trade_date,close")
    if name in INDEXES:
        fields = "trade_date,open,close" if name == "chinext" else "trade_date,close"
        return name, INDEXES[name], _series("index_daily", INDEXES[name], fields)
    code = ETFS[name]
    px = _series("fund_daily", code, "trade_date,close")
    adj = _series("fund_adj", code, "trade_date,adj_factor")
    df = px.merge(adj, on="trade_date", how="left", validate="one_to_one")
    if df["adj_factor"].isna().any():
        raise RuntimeError(f"{code}: {df['adj_factor'].isna().sum()} sessions lack adj_factor")
    return name, code, df


def fetch() -> None:
    manifest_path = INPUTS / "manifest.json"
    if manifest_path.exists():
        raise SystemExit("inputs already frozen; refusing to overwrite")
    INPUTS.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(4) as pool:
        got = list(pool.map(_fetch_one, [*INDEXES, "gold", *ETFS]))
    series = {}
    for name, code, df in got:
        close = pd.to_numeric(df["close"])
        if close.isna().any() or (close <= 0).any():
            raise RuntimeError(f"{code}: missing or non-positive close")
        path = INPUTS / f"{name}.csv"
        df.to_csv(path, index=False)
        series[name] = {"ts_code": code, "rows": len(df), "first": df["trade_date"].iloc[0],
                        "last": df["trade_date"].iloc[-1],
                        "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        print(name, {k: v for k, v in series[name].items() if k != "sha256"})
    manifest_path.write_text(json.dumps(
        {"provider": "tushare", "captured_at": datetime.now(timezone.utc).isoformat(),
         "series": series}, indent=2, sort_keys=True) + "\n")


def _read(name: str, manifest: dict) -> pd.DataFrame:
    path = INPUTS / f"{name}.csv"
    if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["series"][name]["sha256"]:
        raise RuntimeError(f"{name}: input does not match manifest")
    df = pd.read_csv(path)
    df["trade_date"] = pd.to_datetime(df["trade_date"], format="%Y%m%d")
    return df.set_index("trade_date")


def load() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Returns (net daily returns, adjusted ETF closes, ChiNext open/close, manifest)."""
    manifest = json.loads((INPUTS / "manifest.json").read_text())
    cal = _read("csi300", manifest).index
    levels = pd.DataFrame(index=cal)
    for name in ("csi300", "lowvol", "dividend", "bond"):
        levels[name] = _read(name, manifest)["close"]
    gold = _read("gold", manifest)["close"]
    levels["gold"] = gold.reindex(cal.union(gold.index)).ffill().reindex(cal)
    for name in levels:
        inside = levels[name].loc[levels[name].first_valid_index():]
        if inside.isna().any():
            raise RuntimeError(f"{name}: {inside.isna().sum()} missing sessions")
    rets = levels.pct_change(fill_method=None)
    for name, fee in FEES.items():
        rets[name] -= fee / YEAR
    rets["cash"] = CASH / YEAR
    etf = pd.DataFrame({n: (d := _read(n, manifest))["close"] * d["adj_factor"] for n in ETFS})
    return rets.iloc[1:], etf, _read("chinext", manifest), manifest


# ---------------------------------------------------------------- mechanics

def rebalance_days(index: pd.DatetimeIndex, freq: str = "Q") -> np.ndarray:
    """Positions of the first session of each new period (the first row is never one)."""
    period = index.to_period(freq)
    return np.flatnonzero(np.r_[False, period[1:] != period[:-1]])


def portfolio(rets: pd.DataFrame, weights: dict[str, float], freq: str = "Q",
              side_bps: float = 5.0) -> pd.Series:
    """Drifting holdings, reset to target at the close of each rebalance day."""
    if abs(sum(weights.values()) - 1) > 1e-9:
        raise ValueError("weights must sum to 1")
    growth = 1 + rets[list(weights)].to_numpy()
    if np.isnan(growth).any():
        raise ValueError("missing returns inside the window")
    target = np.array(list(weights.values()))
    out = np.empty(len(growth))
    edges = [0, *(rebalance_days(rets.index, freq) + 1), len(growth)]
    for a, b in itertools.pairwise(edges):
        if a == b:
            continue
        value = target * np.cumprod(growth[a:b], axis=0)
        total = value.sum(axis=1)
        out[a:b] = total / np.r_[1.0, total[:-1]] - 1
        if b < len(growth):
            turnover = np.abs(value[-1] / total[-1] - target).sum()
            out[b - 1] = (1 + out[b - 1]) * (1 - turnover * side_bps / 1e4) - 1
    return pd.Series(out, index=rets.index)


def rotation(rets: pd.DataFrame, side_bps: float = 5.0, lookback: int = 126) -> pd.Series:
    """Month-end signal at close[t], traded at close[t+1], so first earned on t+2."""
    names = ["csi300", "gold", "bond", "cash"]
    data = rets[names].to_numpy()
    logs = np.vstack([np.zeros(4), np.cumsum(np.log1p(data), axis=0)])
    signal_days = rebalance_days(rets.index, "M") - 1
    held = np.full(len(data), 3)
    for t in signal_days[signal_days + 1 >= lookback]:
        momentum = logs[t + 1] - logs[t + 1 - lookback]
        best = int(np.argmax(momentum[:3]))
        held[t + 2:] = best if momentum[best] > momentum[3] else 3
    out = data[np.arange(len(data)), held]
    traded = np.r_[held[1:] != held[:-1], False]  # the trade happens at the prior close
    return pd.Series((1 + out) * (1 - traded * 2 * side_bps / 1e4) - 1, index=rets.index)


def sharpe(r, cash: float = CASH) -> float:
    r = np.asarray(r)
    return float((r.mean() - cash / YEAR) / r.std(ddof=1) * np.sqrt(YEAR))


def max_drawdown(r) -> float:
    eq = np.r_[1.0, np.cumprod(1 + np.asarray(r))]
    return float((eq / np.maximum.accumulate(eq) - 1).min())


def stats(r: pd.Series) -> dict:
    eq = np.r_[1.0, np.cumprod(1 + r.to_numpy())]
    yearly = (1 + r).groupby(r.index.year).prod() - 1
    span = int(3 * YEAR)
    rolling = (eq[span:] / eq[:-span]) ** (1 / 3) - 1 if len(eq) > span else np.array([np.nan])
    return {"start": str(r.index[0].date()), "end": str(r.index[-1].date()), "n": len(r),
            "cagr": float(eq[-1] ** (YEAR / len(r)) - 1),
            "vol": float(r.std() * np.sqrt(YEAR)), "sharpe": sharpe(r),
            "maxdd": max_drawdown(r), "worst_year": float(yearly.min()),
            "worst_year_label": int(yearly.idxmin()),
            "worst_3y_cagr": float(rolling.min()),
            "negative_3y_share": float((rolling < 0).mean())}


def capm(r: pd.Series, bench: pd.Series, lags: int = 20) -> dict:
    """Annual alpha and beta on excess returns, Newey-West t-statistic."""
    y, x = r.to_numpy() - CASH / YEAR, bench.to_numpy() - CASH / YEAR
    design = np.column_stack([np.ones_like(x), x])
    inv = np.linalg.inv(design.T @ design)
    coef = inv @ design.T @ y
    score = design * (y - design @ coef)[:, None]
    meat = score.T @ score
    for lag in range(1, lags + 1):
        g = score[lag:].T @ score[:-lag]
        meat += (1 - lag / (lags + 1)) * (g + g.T)
    se = np.sqrt(np.diag(inv @ meat @ inv))
    return {"alpha": float(coef[0] * YEAR), "beta": float(coef[1]),
            "alpha_t": float(coef[0] / se[0])}


def bootstrap(a: pd.Series, b: pd.Series, block: int = BLOCK) -> dict:
    """Paired circular-block interval for Sharpe(a) - Sharpe(b), from block sums."""
    n = len(a)
    count = n // block
    starts = np.random.default_rng(SEED).integers(0, n, (DRAWS, count))

    def draw(r: pd.Series) -> np.ndarray:
        x = r.to_numpy() - CASH / YEAR
        x = np.r_[x, x[:block]]
        c1, c2 = np.r_[0, np.cumsum(x)], np.r_[0, np.cumsum(x * x)]
        m = count * block
        s1 = (c1[starts + block] - c1[starts]).sum(1) / m
        s2 = (c2[starts + block] - c2[starts]).sum(1) / m
        return s1 / np.sqrt((s2 - s1**2) * m / (m - 1)) * np.sqrt(YEAR)

    diff = draw(a) - draw(b)
    lo, hi = np.percentile(diff, [1.25, 98.75])
    return {"block": block, "lo": float(lo), "hi": float(hi),
            "median": float(np.median(diff)), "share_positive": float((diff > 0).mean())}


def compare(a: pd.Series, b: pd.Series) -> dict:
    half = len(a) // 2
    limit = a.index[-1] - pd.DateOffset(years=3)
    starts = [0] + [int(i) for i in rebalance_days(a.index) if a.index[i] <= limit]
    diffs = [sharpe(a.iloc[i:]) - sharpe(b.iloc[i:]) for i in starts]
    return {"split_at": str(a.index[half].date()),
            "halves": [{"arm": stats(a.iloc[s]), "bench": stats(b.iloc[s]),
                        "capm": capm(a.iloc[s], b.iloc[s])}
                       for s in (slice(0, half), slice(half, None))],
            "starts": {"n": len(starts), "share_better": float(np.mean(np.array(diffs) > 0)),
                       "worst": float(min(diffs)), "median": float(np.median(diffs))},
            "capm": capm(a, b),
            "bootstrap": bootstrap(a, b),
            "bootstrap_other_blocks": [bootstrap(a, b, k) for k in (20, 250)]}


def vol_matched(bench: pd.Series, target: pd.Series) -> tuple[pd.Series, float]:
    w = min(1.0, float(target.std() / bench.std()))
    return w * bench + (1 - w) * CASH / YEAR, w


def verdict(gates: dict[str, bool]) -> str:
    values = list(gates.values())
    if not all(values[:5]):
        return "FAIL"
    return "CONFIRMED" if values[5] else "PASS_UNCONFIRMED"


# ---------------------------------------------------------------- study

def implementation_gap(actual: pd.Series, modelled: pd.Series) -> dict:
    both = pd.concat([actual, modelled], axis=1, keys=["a", "m"]).dropna()
    a, m = stats(both["a"]), stats(both["m"])
    return {"start": a["start"], "etf": a, "modelled": m, "gap": a["cagr"] - m["cagr"],
            "tracking_error": float((both["a"] - both["m"]).std() * np.sqrt(YEAR))}


def run() -> dict:
    sys.path.insert(0, str(ROOT / "scripts"))
    from edge_test_trend_timing import equity_curve

    rets, etf, chinext, manifest = load()
    out: dict = {"manifest": manifest, "cash": CASH, "fees": FEES}

    # D
    live = rets[rets.index > LAUNCH]
    lv, mk = live["lowvol"], live["csi300"]
    cmp_d = compare(lv, mk)
    sd, sm = stats(lv), stats(mk)
    h = cmp_d["halves"]
    gates_d = {"D1": sd["sharpe"] > sm["sharpe"], "D2": sd["maxdd"] - sm["maxdd"] >= 0.05,
               "D3": all(x["arm"]["sharpe"] > x["bench"]["sharpe"] for x in h),
               "D4": cmp_d["starts"]["share_better"] >= 0.8,
               "D5": all(x["capm"]["alpha"] > 0 for x in h),
               "D6": cmp_d["bootstrap"]["lo"] > 0}
    full = rets.dropna(subset=["lowvol"])
    back = full[full.index <= LAUNCH]
    etf_ret = etf.pct_change(fill_method=None)
    impl_d = implementation_gap(etf_ret["etf_lowvol"], rets["lowvol"])
    out["D"] = {"arm": sd, "bench": sm, "compare": cmp_d, "gates": gates_d,
                "verdict": verdict(gates_d), "etf": impl_d,
                "plain_dividend": stats(live["dividend"]),
                "vs_plain_dividend": capm(lv, live["dividend"]),
                "backfilled": {"arm": stats(back["lowvol"]), "bench": stats(back["csi300"])},
                "full": {"arm": stats(full["lowvol"]), "bench": stats(full["csi300"])}}

    # G
    g, mk = portfolio(rets, EQUAL), rets["csi300"]
    cmp_g = compare(g, mk)
    sg, sm = stats(g), stats(mk)
    h = cmp_g["halves"]
    mix, w = vol_matched(mk, g)
    third = dict.fromkeys(("csi300", "bond", "cash"), 1 / 3)
    no_gold = stats(portfolio(rets, third))
    gates_g = {"G1": sg["sharpe"] > sm["sharpe"], "G2": sg["maxdd"] > max_drawdown(mix),
               "G3": all(x["arm"]["sharpe"] > x["bench"]["sharpe"] for x in h),
               "G4": cmp_g["starts"]["share_better"] >= 0.8,
               "G5": no_gold["sharpe"] > sm["sharpe"],
               "G6": cmp_g["bootstrap"]["lo"] > 0}

    legs = {"csi300": "etf_csi300", "gold": "etf_gold", "bond": "etf_bond", "cash": "etf_cash"}
    real = etf[list(legs.values())].dropna().pct_change(fill_method=None).iloc[1:]
    real.columns = list(legs)
    impl_g = implementation_gap(portfolio(real, EQUAL),
                                portfolio(rets.loc[real.index], EQUAL))

    steps = (0.1, 0.2, 0.3, 0.4)
    grid = []
    for combo in itertools.product(steps, repeat=4):
        if abs(sum(combo) - 1) < 1e-9:
            r = portfolio(rets, dict(zip(EQUAL, combo)))
            grid.append((sharpe(r), max_drawdown(r)))
    flat_gold = rets.copy()
    flat_gold["gold"] += CASH / YEAR - flat_gold["gold"].mean()
    half_lv = {"csi300": 0.125, "lowvol": 0.125, "gold": 0.25, "bond": 0.25, "cash": 0.25}
    cash_sens = {}
    for c in (0.01, 0.025, 0.035):
        alt = rets.assign(cash=c / YEAR)
        cash_sens[str(c)] = {"G": sharpe(portfolio(alt, EQUAL), c), "csi300": sharpe(mk, c),
                             "no_gold": sharpe(portfolio(alt, third), c)}
    out["G"] = {
        "arm": sg, "bench": sm, "compare": cmp_g, "gates": gates_g, "verdict": verdict(gates_g),
        "vol_matched_mix": {"csi300_weight": w, **stats(mix)}, "no_gold": no_gold, "etf": impl_g,
        "assets": {n: stats(rets[n]) for n in ("gold", "bond")},
        "gold_zero_premium": stats(portfolio(flat_gold, EQUAL)),
        "sixty_forty": stats(portfolio(rets, {"csi300": 0.6, "bond": 0.4})),
        "rotation": stats(rotation(rets)),
        "post_launch": {"G": stats(g[g.index > LAUNCH]),
                        "half_lowvol": stats(portfolio(live, half_lv))},
        "rebalance": {f: stats(portfolio(rets, EQUAL, f)) for f in ("M", "Y")},
        "cost": {str(b): stats(portfolio(rets, EQUAL, side_bps=b)) for b in (10, 20)},
        "cash_sensitivity": cash_sens,
        "grid": {"cells": len(grid),
                 "share_beating_csi300": float(np.mean([s > sm["sharpe"] for s, _ in grid])),
                 "equal_weight_percentile": float(np.mean([s < sg["sharpe"] for s, _ in grid])),
                 "sharpe_min": min(s for s, _ in grid), "sharpe_max": max(s for s, _ in grid),
                 "maxdd_worst": min(d for _, d in grid)}}

    for key in ("D", "G"):
        if out[key]["etf"]["gap"] < -0.01:
            out[key]["verdict"] += "_NOT_TRADABLE_AS_MODELLED"

    # Existing ChiNext timing, common window
    cur = equity_curve(chinext.reset_index().ffill(), 50, 200, dividend_yield=0.005,
                       cash_annual=CASH).set_index("date")
    common = cur.index[cur.index > LAUNCH]
    out["common_window"] = {
        "chinext_timed": stats(cur.loc[common, "net"]), "chinext_hold": stats(cur.loc[common, "bh"]),
        "lowvol": stats(rets.loc[common, "lowvol"]), "G": stats(g.loc[common]),
        "csi300": stats(rets.loc[common, "csi300"]),
        "corr": {"timed_vs_lowvol": float(cur.loc[common, "net"].corr(rets.loc[common, "lowvol"])),
                 "timed_vs_G": float(cur.loc[common, "net"].corr(g.loc[common]))}}
    return out


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    if mode == "fetch":
        fetch()
        return 0
    out = run()
    payload = json.dumps(out, sort_keys=True, allow_nan=False)
    out["analysis_sha256"] = hashlib.sha256(payload.encode()).hexdigest()
    RESULT.write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    for key in ("D", "G"):
        print(key, out[key]["verdict"], out[key]["gates"])
    print(out["analysis_sha256"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
