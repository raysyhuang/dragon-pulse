"""Which A-share session a scan's data must end on.

A wall-clock date is not a session: a run delayed past midnight, a holiday,
or a pre-open run all name a day whose bars do not exist. Resolve the
session from the exchange calendar, then refuse data that does not reach it.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime, time, timedelta
from typing import Callable, Iterable, Optional
from zoneinfo import ZoneInfo

from .input_bundle import assert_provider_access_allowed

SHANGHAI = ZoneInfo("Asia/Shanghai")
SESSION_CLOSE = time(15, 0)
_LOOKBACK_DAYS = 30


class SessionError(RuntimeError):
    """The expected session cannot be established or the data does not reach it."""


def fetch_open_sessions(start: date, end: date, token: Optional[str] = None) -> list[date]:
    """Open SSE sessions in [start, end] from the Tushare trade calendar."""
    assert_provider_access_allowed("fetch_open_sessions")
    import tushare as ts  # pyright: ignore[reportMissingModuleSource]

    token = token or os.environ.get("TUSHARE_TOKEN")
    if not token:
        raise SessionError("TUSHARE_TOKEN is not set; cannot read the trade calendar")
    df = ts.pro_api(token=token).trade_cal(
        exchange="SSE",
        start_date=start.strftime("%Y%m%d"),
        end_date=end.strftime("%Y%m%d"),
        is_open="1",
        fields="cal_date,is_open",
    )
    if df is None or df.empty:
        # An empty calendar cannot tell a holiday from an outage.
        raise SessionError(f"trade_cal returned no open sessions for {start}..{end}")
    return sorted(datetime.strptime(str(d), "%Y%m%d").date() for d in df["cal_date"])


def latest_closed_session(asof: date, now: datetime, sessions: Iterable[date]) -> date:
    """Latest open session on or before ``asof`` whose 15:00 close has passed by ``now``."""
    now_sh = now.astimezone(SHANGHAI)
    closed = [
        d for d in sessions
        if d <= asof and datetime.combine(d, SESSION_CLOSE, SHANGHAI) <= now_sh
    ]
    if not closed:
        raise SessionError(f"no closed session on or before {asof} as of {now_sh:%Y-%m-%d %H:%M}")
    return max(closed)


def resolve_session(
    asof: Optional[date] = None,
    now: Optional[datetime] = None,
    calendar: Callable[[date, date], list[date]] = fetch_open_sessions,
) -> date:
    now = now or datetime.now(SHANGHAI)
    asof = asof or now.astimezone(SHANGHAI).date()
    return latest_closed_session(asof, now, calendar(asof - timedelta(days=_LOOKBACK_DAYS), asof))


def require_bar_through(label: str, last_bar: Optional[date], session: date) -> None:
    if last_bar != session:
        raise SessionError(
            f"{label} data ends {last_bar or 'empty'}, expected session {session}; refusing to scan"
        )


def main() -> int:
    """Print the latest closed session (YYYY-MM-DD) for workflows to name their outputs."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.parse_args()
    from dotenv import load_dotenv

    load_dotenv()
    print(resolve_session().isoformat())
    return 0


if __name__ == "__main__":
    sys.exit(main())
