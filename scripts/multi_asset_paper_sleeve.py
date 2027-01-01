#!/usr/bin/env python3
"""Daily paper record for the fixed-weight multi-asset rule (hypothesis G).

Rule, unchanged from docs/research/2027-01-01-prereg-dividend-lowvol-multi-asset.md:
25% CSI300 total return, 25% gold, 25% treasury, 25% cash; reset to target at the close
of the first session of each calendar quarter; 5 bps on each side; fund fees deducted.

PAPER ONLY: no orders, no alerts. The ledger starts at the first recorded session, which
is labelled INCEPTION and earns nothing, so it never contains backfilled performance.
Every run recomputes the whole path and refuses to write if a recorded row would change.

  python scripts/multi_asset_paper_sleeve.py            # record completed sessions
  python scripts/multi_asset_paper_sleeve.py --status   # print only

Exit codes: 0 recorded or nothing new, 1 stale provider data, 2 provider error,
3 ledger conflict.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from allocation_study import CASH, EQUAL, FEES, YEAR  # noqa: E402
from chinext_timing_paper_sleeve import (  # noqa: E402
    ProviderError, _atomic_write, _load_env, latest_expected_session, unpack)

ROOT = Path(__file__).resolve().parent.parent
LEDGER = ROOT / "outputs" / "paper_lab" / "multi_asset_paper_ledger.jsonl"
SOURCES = {"csi300": ("index_daily", "H00300.CSI"), "bond": ("index_daily", "000012.SH"),
           "gold": ("sge_daily", "Au99.99")}
SIDE_BPS = 5.0
LABELS = {"sleeve": "multi_asset_equal_weight", "evidence_label": "RESEARCH_ONLY_NON_BINDING",
          "execution_status": "PAPER_ONLY_NO_ORDERS"}


def fetch(start: str, end: str) -> pd.DataFrame:
    """Closes on A-share sessions that every source has reached."""
    series = {}
    for name, (api, code) in SOURCES.items():
        body = {"api_name": api, "token": os.environ["TUSHARE_TOKEN"],
                "params": {"ts_code": code, "start_date": start, "end_date": end},
                "fields": "trade_date,close"}
        reply = requests.post("https://api.tushare.pro", timeout=60, json=body)
        reply.raise_for_status()
        rows = unpack(reply.json(), ("trade_date", "close"), code)
        if not rows:
            raise ProviderError(f"{code}: no rows for {start}..{end}")
        s = pd.Series({r["trade_date"]: float(r["close"] or 0) for r in rows}).sort_index()
        if len(s) != len(rows) or not (s > 0).all():
            raise ProviderError(f"{code}: duplicate dates or non-positive closes")
        series[name] = s
    return align(series)


def align(series: dict[str, pd.Series]) -> pd.DataFrame:
    """Sessions come from CSI300. Gold may skip one and is then carried forward, but only
    when a later gold close proves it was skipped rather than late."""
    ready = min(s.index[-1] for s in series.values())
    days = series["csi300"].index
    days = days[days <= ready]
    out = pd.DataFrame({"csi300": series["csi300"].reindex(days),
                        "bond": series["bond"].reindex(days),
                        "gold": series["gold"].reindex(days, method="ffill")})
    if out.isna().any().any():
        raise ProviderError(f"missing closes: {out.isna().sum().to_dict()}")
    out.index = pd.to_datetime(out.index, format="%Y%m%d")
    return out


def build_rows(closes: pd.DataFrame, inception: str) -> list[dict]:
    closes = closes[closes.index >= pd.Timestamp(inception)]
    if closes.empty or str(closes.index[0].date()) != inception:
        raise ProviderError(f"inception session {inception} is missing from provider data")
    hold, bench, rows = dict(EQUAL), 1.0, []
    prior = None
    for day, px in closes.iterrows():
        before, rebalanced = sum(hold.values()), False
        if prior is not None:
            last_day, last = prior
            growth = {k: px[k] / last[k] - FEES[k] / YEAR for k in SOURCES}
            hold = {k: v * growth.get(k, 1 + CASH / YEAR) for k, v in hold.items()}
            bench *= growth["csi300"]
            rebalanced = day.to_period("Q") != last_day.to_period("Q")
            if rebalanced:
                total = sum(hold.values())
                traded = sum(abs(hold[k] - EQUAL[k] * total) for k in hold)
                total -= traded * SIDE_BPS / 1e4
                hold = {k: w * total for k, w in EQUAL.items()}
        equity = sum(hold.values())
        rows.append({**LABELS, "trade_date": str(day.date()),
                     "record_origin": "INCEPTION" if prior is None else "FORWARD_PAPER",
                     "closes": {k: float(px[k]) for k in SOURCES},
                     "net_return": round(equity / before - 1, 8),
                     "paper_equity": round(equity, 8), "csi300_equity": round(bench, 8),
                     "weights": {k: round(v / equity, 6) for k, v in hold.items()},
                     "rebalanced": rebalanced})
        prior = (day, px)
    return rows


def read_ledger() -> list[dict]:
    if not LEDGER.exists():
        return []
    return [json.loads(line) for line in LEDGER.read_text().splitlines() if line.strip()]


def merge(recorded: list[dict], fresh: list[dict]) -> list[dict]:
    """New rows only. Raises ValueError if any recorded row would change or disappear."""
    for i, old in enumerate(recorded):
        new = fresh[i] if i < len(fresh) else None
        if old != new:
            raise ValueError(f"recorded session {old.get('trade_date')} does not match "
                             f"provider data: recorded {old}, recomputed {new}")
    return fresh[len(recorded):]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--status", action="store_true", help="print without writing")
    args = ap.parse_args()
    _load_env()
    if not os.getenv("TUSHARE_TOKEN"):
        raise SystemExit("TUSHARE_TOKEN not set")

    recorded = read_ledger()
    try:
        expected = latest_expected_session(os.environ["TUSHARE_TOKEN"])
        if expected is None:
            raise ProviderError("calendar unavailable")
        today = pd.Timestamp(datetime.now(ZoneInfo("Asia/Shanghai")).date())
        start = (pd.Timestamp(recorded[0]["trade_date"]) if recorded else today) \
            - pd.Timedelta(days=30)
        closes = fetch(start.strftime("%Y%m%d"), expected)
        if closes.empty:
            raise ProviderError("no session is covered by every source")
        inception = recorded[0]["trade_date"] if recorded else str(closes.index[-1].date())
        fresh = build_rows(closes, inception)
    except (ProviderError, requests.RequestException) as exc:
        print(f"PROVIDER_ERROR: {exc}")
        return 2

    last = fresh[-1]
    stale = last["trade_date"].replace("-", "") < expected
    print(f"multi-asset paper sleeve: {last['trade_date']} (expected {expected}) "
          f"{'STALE' if stale else 'CURRENT'}")
    print(f"  since {inception}: {last['paper_equity'] - 1:+.2%}  "
          f"CSI300 {last['csi300_equity'] - 1:+.2%}  weights {last['weights']}")
    if stale and not recorded:
        print("::error::refusing to set inception from stale data")
        return 1
    try:
        new = merge(recorded, fresh)
    except ValueError as exc:
        print(f"::error::{exc}")
        return 3
    if not args.status and new:
        LEDGER.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(LEDGER, "".join(json.dumps(r, sort_keys=True) + "\n"
                                      for r in recorded + new))
    print(f"  rows: {len(recorded)} recorded, {len(new)} new{' (not written)' if args.status else ''}")
    return 1 if stale else 0


if __name__ == "__main__":
    raise SystemExit(main())
