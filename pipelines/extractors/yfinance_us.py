"""yfinance extractors: US end-of-day prices and corporate actions for ONE business date.

yfinance is a library over Yahoo's unofficial API (Tech Doc 3.1), not a raw file, so what gets
landed is a CSV of the values it returned, written as text (Python's exact float text, never
rounded). Only the business date's row is kept: free vendors re-adjust past prices after a split,
so re-downloading history would silently rewrite it (P02 deep dive §4).
"""

import csv
import io
import time
from collections.abc import Iterable
from datetime import date, timedelta

import pandas as pd

PRICE_COLUMNS = ["symbol", "date", "open", "high", "low", "close", "adj_close", "volume"]
ACTION_COLUMNS = ["symbol", "action_type", "ex_date", "value"]


def history(symbols: Iterable[str], business_date: date) -> dict[str, pd.DataFrame]:
    """One day of unadjusted history (prices + actions) per symbol, from Yahoo via yfinance."""
    import yfinance as yf  # type: ignore[import-untyped]  # no stubs; network code only

    frames = {}
    for symbol in symbols:
        frames[symbol] = yf.Ticker(symbol.replace("/", "-")).history(  # BRK/B -> BRK-B on Yahoo
            start=business_date.isoformat(),
            end=(business_date + timedelta(days=1)).isoformat(),  # Yahoo's end date is exclusive
            auto_adjust=False,  # the default rewrites prices for dividends and splits
            actions=True,
        )
        time.sleep(0.3)
    return frames


def _today(frame: pd.DataFrame, business_date: date) -> pd.DataFrame:
    return frame[[ts.date() == business_date for ts in pd.DatetimeIndex(frame.index)]]


def prices_csv(frames: dict[str, pd.DataFrame], business_date: date) -> bytes:
    """CSV (symbol,date,open,high,low,close,adj_close,volume) of each symbol's business-date row."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(PRICE_COLUMNS)
    for symbol in sorted(frames):
        today = _today(frames[symbol], business_date)
        for ts, (_, r) in zip(pd.DatetimeIndex(today.index), today.iterrows(), strict=True):
            writer.writerow(
                [
                    symbol,
                    ts.date().isoformat(),
                    r["Open"],
                    r["High"],
                    r["Low"],
                    r["Close"],
                    r["Adj Close"],
                    r["Volume"],
                ]
            )
    return out.getvalue().encode("utf-8")


def actions_rows(frames: dict[str, pd.DataFrame], business_date: date) -> bytes:
    """CSV (symbol,action_type,ex_date,value): splits and dividends whose ex-date is the date."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(ACTION_COLUMNS)
    for symbol in sorted(frames):
        today = _today(frames[symbol], business_date)
        for ts, (_, r) in zip(pd.DatetimeIndex(today.index), today.iterrows(), strict=True):
            if r["Dividends"] > 0:
                writer.writerow([symbol, "DIVIDEND", ts.date().isoformat(), r["Dividends"]])
            if r["Stock Splits"] > 0:
                writer.writerow([symbol, "SPLIT", ts.date().isoformat(), r["Stock Splits"]])
    return out.getvalue().encode("utf-8")
