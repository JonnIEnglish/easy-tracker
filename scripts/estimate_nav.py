"""Estimate a fund's NAV per unit when EasyETFs doesn't publish one.

The instrument pages stopped showing "Price / NAV" after the site redesign in
November 2026. This module carries the NAV forward from the most recent known
value (published or estimated) using the fund's own daily PCF weights and
closing prices converted to rand:

    NAV(d) = NAV(d-1) * (1 + sum_i w_i(d) * r_i(d)) * (1 - TER / 252)

Conventions (checked against six months of published NAVs, see
reports/active-vs-hold):

- The PCF file dated D lists the portfolio held *during* day D.
- A NAV row's ``nav_date`` is the business day *after* the closing prices it
  reflects. Published rows follow this, so estimated rows do too, and the two
  series join without a gap or a double-counted day.

Everything apart from ``download_closes`` is pure and unit-tested.
"""
from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import date
from io import StringIO
from typing import Any

import pandas as pd

ESTIMATE_SOURCE = "estimate:pcf-weights+yfinance-closes"
TRADING_DAYS = 252
FX_TICKERS = {"USD": "ZAR=X", "EUR": "EURZAR=X", "GBP": "GBPZAR=X", "CAD": "CADZAR=X"}
# A daily price ratio this far from 1 is a ZAC/ZAR unit flip in the feed, not a real move.
SCALE_FLIP_RATIO = 20.0


@dataclass(frozen=True)
class Instrument:
    name: str
    yf_ticker: str | None
    price_currency: str  # currency the yfinance price is quoted in (ZAR for .JO, in cents)


def cash_currency(name: str) -> str | None:
    """'INAV - USD.CASH' -> 'USD'; None for anything that isn't a cash line."""
    upper = str(name).upper()
    if not upper.startswith("INAV") or not upper.endswith(".CASH"):
        return None
    return upper.rsplit("-", 1)[-1].strip().split(".")[0]


def price_date_for_nav_date(nav_date: pd.Timestamp) -> pd.Timestamp:
    return (pd.Timestamp(nav_date) - pd.offsets.BDay(1)).normalize()


def nav_date_for_price_date(price_date: pd.Timestamp) -> pd.Timestamp:
    return (pd.Timestamp(price_date) + pd.offsets.BDay(1)).normalize()


def last_complete_price_date(run_date: date) -> pd.Timestamp:
    """Latest business day whose closes are final when running on ``run_date`` (UTC).

    Today's bars are excluded: the scheduled runs happen before the JSE and US closes.
    """
    return (pd.Timestamp(run_date) - pd.offsets.BDay(1)).normalize()


def anchor_for_fund(nav_history: pd.DataFrame, fund_code: str) -> tuple[pd.Timestamp, float] | None:
    """Most recent weekday NAV row (published or estimated) for the fund: (nav_date, nav_zac)."""
    if nav_history.empty:
        return None
    df = nav_history[nav_history["fund_code"].astype(str) == fund_code].copy()
    df["nav_date"] = pd.to_datetime(df["nav_date"], errors="coerce")
    df["nav_zac"] = pd.to_numeric(df["nav_zac"], errors="coerce")
    df["_captured"] = pd.to_datetime(df["captured_at_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["nav_date", "nav_zac"])
    # Weekend captures repeat Friday's NAV; anchoring on them would shift the price date.
    df = df[df["nav_date"].dt.day_of_week < 5]
    if df.empty:
        return None
    row = df.sort_values(["nav_date", "_captured"]).iloc[-1]
    return pd.Timestamp(row["nav_date"]).normalize(), float(row["nav_zac"])


def instruments_from_config(holdings: pd.DataFrame, ticker_map: pd.DataFrame) -> dict[str, Instrument]:
    mapped: dict[str, tuple[str, str]] = {}
    if not ticker_map.empty:
        for row in ticker_map.to_dict(orient="records"):
            ticker = row.get("yfinance_ticker")
            if isinstance(ticker, str) and ticker.strip():
                mapped[str(row["instrument"])] = (ticker.strip(), str(row.get("currency") or "USD").upper())
    out: dict[str, Instrument] = {}
    for name, ccy in holdings[["instrument", "currency"]].drop_duplicates("instrument").itertuples(index=False):
        if cash_currency(name):
            out[name] = Instrument(name, None, cash_currency(name) or "ZAR")
        elif name in mapped:
            ticker, price_ccy = mapped[name]
            out[name] = Instrument(name, ticker, "ZAR" if ticker.endswith(".JO") else price_ccy)
        else:
            out[name] = Instrument(name, None, str(ccy).upper())
    return out


def _clean_returns(prices: pd.Series) -> pd.Series:
    """Daily returns, undoing ZAC/ZAR (x100) unit flips in the price feed.

    On a flip day the real move is kept: the ratio is rescaled by the factor of 100
    rather than discarded.
    """
    ratio = prices / prices.shift(1)
    ratio = ratio.mask(ratio > SCALE_FLIP_RATIO, ratio / 100)
    ratio = ratio.mask(ratio < 1 / SCALE_FLIP_RATIO, ratio * 100)
    return (ratio - 1).fillna(0.0)


def zar_returns(closes: pd.DataFrame, instruments: dict[str, Instrument], days: pd.DatetimeIndex) -> tuple[pd.DataFrame, list[str]]:
    """Daily rand returns per instrument on ``days``. Returns (frame, unpriced instrument names).

    Missing closes (holidays) carry forward, i.e. a zero return that day. Instruments
    without a usable price series get a zero return and are reported back.
    """
    closes = closes.sort_index()
    closes = closes.reindex(closes.index.union(days)).ffill().reindex(days)
    fx = {ccy: closes[t] for ccy, t in FX_TICKERS.items() if t in closes and closes[t].notna().any()}
    fx["ZAR"] = pd.Series(1.0, index=days)
    out: dict[str, pd.Series] = {}
    unpriced: list[str] = []
    for name, inst in instruments.items():
        ccy = inst.price_currency
        if ccy not in fx:
            unpriced.append(name)
            out[name] = pd.Series(0.0, index=days)
            continue
        if inst.yf_ticker is None:
            if cash_currency(name):
                out[name] = _clean_returns(fx[ccy])
            else:
                unpriced.append(name)
                out[name] = pd.Series(0.0, index=days)
            continue
        if inst.yf_ticker not in closes or closes[inst.yf_ticker].isna().all():
            unpriced.append(name)
            out[name] = pd.Series(0.0, index=days)
            continue
        price = closes[inst.yf_ticker].bfill()
        local = _clean_returns(price)
        fx_ret = _clean_returns(fx[ccy])
        out[name] = (1 + local) * (1 + fx_ret) - 1
    frame = pd.DataFrame(out, index=days)
    # The first row has no prior close to compare against.
    if not frame.empty:
        frame.iloc[0] = 0.0
    return frame, unpriced


def weights_on(weights: pd.DataFrame, day: pd.Timestamp) -> pd.Series | None:
    """Normalised PCF weights held during ``day`` (latest file dated on or before it)."""
    sub = weights[weights.index <= day]
    if sub.empty:
        return None
    w = sub.iloc[-1].fillna(0.0)
    total = w.sum()
    return w / total if total else None


def estimate_path(
    anchor_price_date: pd.Timestamp,
    anchor_nav: float,
    weights: pd.DataFrame,
    returns: pd.DataFrame,
    ter_pct: float,
) -> list[tuple[pd.Timestamp, float]]:
    """Roll ``anchor_nav`` forward over every business day in ``returns`` after the anchor.

    ``weights``: index = PCF snapshot dates, columns = instruments, values = weights.
    Returns [(price_date, nav_zac), ...].
    """
    fee = 1 - (ter_pct / 100) / TRADING_DAYS
    nav = anchor_nav
    path: list[tuple[pd.Timestamp, float]] = []
    for day in returns.index[returns.index > anchor_price_date]:
        w = weights_on(weights, day)
        if w is None:
            break
        r = returns.loc[day].reindex(w.index).fillna(0.0)
        nav = nav * (1 + float((w * r).sum())) * fee
        path.append((day, nav))
    return path


def weight_matrix(holdings: pd.DataFrame, fund_code: str) -> pd.DataFrame:
    df = holdings[holdings["fund_code"].astype(str) == fund_code].copy()
    if df.empty:
        return pd.DataFrame()
    df["snapshot_date"] = pd.to_datetime(df["snapshot_date"], errors="coerce")
    df["weight"] = pd.to_numeric(df["weight"], errors="coerce")
    df = df.dropna(subset=["snapshot_date", "weight"])
    return df.pivot_table(index="snapshot_date", columns="instrument", values="weight", aggfunc="sum").sort_index()


def estimated_rows(
    nav_history: pd.DataFrame,
    holdings: pd.DataFrame,
    closes: pd.DataFrame,
    instruments: dict[str, Instrument],
    fund_code: str,
    ter_pct: float,
    run_date: date,
    captured_at_utc: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """New estimated NAV rows for dates after the fund's latest NAV, plus unpriced instruments."""
    anchor = anchor_for_fund(nav_history, fund_code)
    weights = weight_matrix(holdings, fund_code)
    if anchor is None or weights.empty:
        return [], []
    anchor_nav_date, anchor_nav = anchor
    start = price_date_for_nav_date(anchor_nav_date)
    end = last_complete_price_date(run_date)
    if end <= start:
        return [], []
    days = pd.bdate_range(start, end)
    held = [c for c in weights.columns if (weights.loc[weights.index >= start, c].fillna(0) != 0).any()]
    returns, unpriced = zar_returns(closes, {k: v for k, v in instruments.items() if k in held}, days)
    path = estimate_path(start, anchor_nav, weights[held], returns, ter_pct)
    rows = [
        {
            "fund_code": fund_code,
            "nav_zac": round(nav, 2),
            "nav_date": nav_date_for_price_date(day).date().isoformat(),
            "source_url": ESTIMATE_SOURCE,
            "captured_at_utc": captured_at_utc,
            "nav_type": "estimated",
        }
        for day, nav in path
    ]
    return rows, sorted(unpriced)


def tickers_needed(instruments: dict[str, Instrument]) -> list[str]:
    tickers = {i.yf_ticker for i in instruments.values() if i.yf_ticker}
    tickers |= {FX_TICKERS[i.price_currency] for i in instruments.values() if i.price_currency in FX_TICKERS}
    return sorted(tickers)


def download_closes(tickers: list[str], start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Daily closes from Yahoo Finance, one column per ticker. Network call."""
    import yfinance as yf

    if not tickers:
        return pd.DataFrame()
    with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
        data = yf.download(
            tickers,
            start=(start - pd.Timedelta(days=10)).date().isoformat(),
            end=(end + pd.Timedelta(days=1)).date().isoformat(),
            auto_adjust=True,
            progress=False,
            threads=True,
        )
    if data is None or data.empty:
        return pd.DataFrame()
    close = data["Close"] if "Close" in data else data
    if isinstance(close, pd.Series):
        close = close.to_frame(tickers[0])
    close.index = pd.to_datetime(close.index).tz_localize(None).normalize()
    return close
