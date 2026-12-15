import sys
from datetime import datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from src.core import cn_data

START, END = datetime(2026, 3, 16), datetime(2026, 3, 20)


def _equity_bars(**_):
    return pd.DataFrame(
        {"日期": ["2026-03-20"], "开盘": [10], "最高": [11], "最低": [9], "收盘": [10], "成交量": [26132]}
    )


def _index_bars(**_):
    return pd.DataFrame(
        {"date": ["2026-03-20"], "open": [10], "high": [11], "low": [9], "close": [10], "volume": [5000]}
    )


@pytest.fixture
def akshare(monkeypatch):
    monkeypatch.setitem(
        sys.modules,
        "akshare",
        SimpleNamespace(stock_zh_a_hist_em=_equity_bars, index_zh_daily_sina=_index_bars),
    )


@pytest.mark.parametrize("code", ["000001", "000016", "000905"])
def test_akshare_keeps_shenzhen_equity_distinct_from_index(akshare, code):
    equity = cn_data._ak_fetch_daily(code, "SZ", START, END, "qfq")
    index = cn_data._ak_fetch_daily(code, "SH", START, END, "qfq")

    # Equity lots become shares; the Sina index volume is already in shares.
    assert equity["Volume"].tolist() == [2_613_200]
    assert index["Volume"].tolist() == [5000]


@pytest.mark.parametrize(
    ("ticker", "asset", "adj"),
    [
        ("000300.SH", "I", None),
        ("399006.SZ", "I", None),
        ("000001.SH", "I", None),
        ("000001.SZ", "E", "qfq"),
        ("600519.SH", "E", "qfq"),
    ],
)
def test_tushare_asset_class(monkeypatch, ticker, asset, adj):
    seen = []

    def pro_bar(**kwargs):
        seen.append(kwargs)
        return pd.DataFrame(
            {"trade_date": ["20260320"], "open": [1], "high": [1], "low": [1], "close": [1], "vol": [2]}
        )

    monkeypatch.setitem(
        sys.modules, "tushare", SimpleNamespace(pro_api=lambda **_: None, pro_bar=pro_bar)
    )
    result = cn_data._tushare_fetch_daily(ticker, START, END, "qfq", "token")

    assert (seen[0]["asset"], seen[0]["adj"]) == (asset, adj)
    assert result["Volume"].tolist() == [200]
