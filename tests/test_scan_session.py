from datetime import date, datetime

import pandas as pd
import pytest

from src.core import session as sess
from src.pipelines import scanner

SH = sess.SHANGHAI
# Fri 27 Nov, Mon 30 Nov, Tue 1 Dec 2026
OPEN = [date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1)]


@pytest.mark.parametrize(
    ("asof", "now", "expected"),
    [
        # Nightly on time, after the close.
        (date(2026, 12, 1), datetime(2026, 12, 1, 17, 30, tzinfo=SH), date(2026, 12, 1)),
        # Nightly delayed past midnight: still names Tuesday's session.
        (date(2026, 12, 2), datetime(2026, 12, 2, 6, 58, tzinfo=SH), date(2026, 12, 1)),
        # Pre-open (or a delayed pre-open before 15:00): previous session.
        (date(2026, 12, 1), datetime(2026, 12, 1, 12, 13, tzinfo=SH), date(2026, 11, 30)),
        # Delayed Friday run lands on Saturday: Friday's session.
        (date(2026, 11, 28), datetime(2026, 11, 28, 2, 20, tzinfo=SH), date(2026, 11, 27)),
        # A UTC clock is converted, not read as Shanghai time.
        (date(2026, 12, 1), datetime.fromisoformat("2026-12-01T07:30:00+00:00"), date(2026, 12, 1)),
        # Historical rerun.
        (date(2026, 11, 30), datetime(2026, 12, 2, 9, 0, tzinfo=SH), date(2026, 11, 30)),
    ],
)
def test_latest_closed_session(asof, now, expected):
    assert sess.latest_closed_session(asof, now, OPEN) == expected


def test_no_closed_session_refuses():
    with pytest.raises(sess.SessionError):
        sess.latest_closed_session(date(2026, 11, 26), datetime(2026, 12, 1, tzinfo=SH), OPEN)


@pytest.mark.parametrize("last_bar", [date(2026, 11, 30), None])
def test_stale_or_missing_bar_refuses(last_bar):
    with pytest.raises(sess.SessionError, match="refusing"):
        sess.require_bar_through("000300.SH", last_bar, date(2026, 12, 1))


def _csi(last: str) -> pd.DataFrame:
    idx = pd.bdate_range(end=last, periods=60)
    return pd.DataFrame({c: 100.0 for c in ("Open", "High", "Low", "Close", "Volume")}, index=idx)


@pytest.fixture
def stub_scan(monkeypatch):
    monkeypatch.setattr(scanner, "resolve_session", lambda asof=None: date(2026, 12, 1))
    monkeypatch.setattr(scanner, "get_top_n_cn_by_market_cap", lambda **_: ["600519.SH"])

    def fake_data_functions(_config):
        def download_range(tickers, **_):
            return {tickers[0]: fake_data_functions.csi}, {"bad_tickers": [], "reasons": {}}

        return None, download_range, {}, "CN"

    monkeypatch.setattr(scanner, "get_data_functions", fake_data_functions)
    return fake_data_functions


@pytest.mark.parametrize("csi", [_csi("2026-11-30"), pd.DataFrame()])
def test_run_scan_refuses_stale_or_empty_index(stub_scan, csi):
    stub_scan.csi = csi
    with pytest.raises(sess.SessionError):
        scanner.run_scan({}, asof_date=None)


def test_run_scan_names_output_for_the_session(stub_scan, monkeypatch):
    stub_scan.csi = _csi("2026-12-01")

    class Reached(Exception):
        pass

    def stop(*_a, **_k):
        raise Reached

    # Stop right after the session check passes.
    monkeypatch.setattr("src.core.cn_data.get_cn_basic_info", stop)
    with pytest.raises(Reached):
        scanner.run_scan({}, asof_date=None)
