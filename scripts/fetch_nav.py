from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from scripts import estimate_nav as E
from scripts.utils import load_funds_config, read_csv_if_exists, reconcile_zac_scale, utc_now, utc_now_iso, write_csv

NAV_HISTORY_PATH = Path("data/nav_history.csv")
HOLDINGS_HISTORY_PATH = Path("data/holdings_history.csv")
TICKER_MAP_PATH = Path("config/ticker_map.csv")
NAV_COLUMNS = ["fund_code", "nav_zac", "nav_date", "source_url", "captured_at_utc", "nav_type"]


@dataclass(frozen=True)
class Fund:
    code: str
    instrument_page: str
    ter_pct: float = 0.0


def configured_funds() -> list[Fund]:
    cfg = load_funds_config()
    return [
        Fund(code=str(row["code"]), instrument_page=str(row["instrument_page"]), ter_pct=float(row.get("ter_pct") or 0.0))
        for row in cfg["funds"]
        if row.get("instrument_page")
    ]


def warn(message: str) -> None:
    """Print a message GitHub Actions shows as a warning annotation on the run."""
    print(f"::warning title=NAV capture::{message}")


def parse_nav_value(html: str) -> float | None:
    match = re.search(
        r"Price\s*/\s*NAV\s*\((ZAC|ZAR)\).*?([0-9][0-9,\s]*(?:\.[0-9]+)?)",
        html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        return None
    currency = match.group(1).upper()
    raw = re.sub(r"[,\s]", "", match.group(2))
    try:
        value = float(raw)
    except ValueError:
        return None
    # The page occasionally labels the same field ZAR (rand) instead of ZAC (cents).
    # Everything downstream is stored in ZAC, so normalize rand readings up by 100x.
    return value * 100 if currency == "ZAR" else value


def _parse_date_value(raw: str) -> date | None:
    cleaned = raw.strip().replace(",", "")
    for fmt in ("%d %B %Y", "%d %b %Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"):
        try:
            return pd.to_datetime(cleaned, format=fmt).date()
        except (ValueError, TypeError):
            continue
    try:
        parsed = pd.to_datetime(cleaned, errors="coerce")
    except Exception:
        return None
    if pd.isna(parsed):
        return None
    return parsed.date()


def parse_nav_date(html: str) -> date | None:
    patterns = [
        r"(?:As[\s-]*of|As[\s-]*at|NAV\s*Date|Date)\s*[:\-]?\s*([0-9]{1,2}\s+[A-Za-z]{3,9}\s+[0-9]{4})",
        r"(?:As[\s-]*of|As[\s-]*at|NAV\s*Date|Date)\s*[:\-]?\s*([0-9]{4}-[0-9]{2}-[0-9]{2})",
        r"(?:As[\s-]*of|As[\s-]*at|NAV\s*Date|Date)\s*[:\-]?\s*([0-9]{1,2}[/-][0-9]{1,2}[/-][0-9]{4})",
    ]
    for pattern in patterns:
        match = re.search(pattern, html, flags=re.IGNORECASE)
        if not match:
            continue
        parsed = _parse_date_value(match.group(1))
        if parsed:
            return parsed
    return None


def parse_nav_observation(html: str, fund_code: str, source_url: str, captured_at_utc: str) -> dict[str, Any] | None:
    nav_value = parse_nav_value(html)
    if nav_value is None:
        return None
    nav_date = parse_nav_date(html)
    if nav_date is None:
        nav_date = pd.to_datetime(captured_at_utc).date()
    return {
        "fund_code": fund_code,
        "nav_zac": float(nav_value),
        "nav_date": nav_date.isoformat(),
        "source_url": source_url,
        "captured_at_utc": captured_at_utc,
        "nav_type": "published",
    }


def fetch_and_parse(fund: Fund, captured_at_utc: str) -> dict[str, Any] | None:
    response = requests.get(fund.instrument_page, timeout=20)
    response.raise_for_status()
    return parse_nav_observation(response.text, fund.code, fund.instrument_page, captured_at_utc)


def last_known_nav_zac(history: pd.DataFrame, fund_code: str) -> float | None:
    if history.empty:
        return None
    rows = history[history["fund_code"].astype(str) == fund_code]
    if rows.empty:
        return None
    rows = rows.assign(_sort_key=pd.to_datetime(rows["captured_at_utc"], utc=True, errors="coerce"))
    rows = rows.sort_values("_sort_key")
    value = rows.iloc[-1]["nav_zac"]
    return float(value) if pd.notna(value) else None


def merge_nav_rows(history: pd.DataFrame, rows: list[dict[str, Any]]) -> pd.DataFrame:
    new_rows = pd.DataFrame(rows, columns=NAV_COLUMNS)
    if history.empty:
        merged = new_rows
    else:
        history = history.copy()
        if "nav_type" not in history.columns:
            history["nav_type"] = "published"
        history["nav_type"] = history["nav_type"].fillna("published")
        merged = pd.concat([history, new_rows], ignore_index=True)
    merged = merged.drop_duplicates(subset=["fund_code", "nav_date", "nav_zac", "source_url"], keep="last")
    return merged.sort_values(["fund_code", "nav_date", "captured_at_utc"]).reindex(columns=NAV_COLUMNS)


def estimate_missing(funds: list[Fund], history: pd.DataFrame, captured_at_utc: str) -> list[dict[str, Any]]:
    """Estimated NAV rows for funds whose page no longer shows a NAV."""
    holdings = read_csv_if_exists(HOLDINGS_HISTORY_PATH)
    if holdings.empty or not funds:
        return []
    instruments = E.instruments_from_config(holdings, read_csv_if_exists(TICKER_MAP_PATH))
    run_date = utc_now().date()
    anchors = [a for a in (E.anchor_for_fund(history, f.code) for f in funds) if a]
    if not anchors:
        return []
    start = min(E.price_date_for_nav_date(d) for d, _ in anchors)
    recent = holdings[pd.to_datetime(holdings["snapshot_date"], errors="coerce") >= start]
    needed = {k: v for k, v in instruments.items() if k in set(recent["instrument"].astype(str))}
    try:
        closes = E.download_closes(E.tickers_needed(needed), start, E.last_complete_price_date(run_date))
    except Exception as exc:
        warn(f"could not download prices for the NAV estimate ({exc})")
        return []
    rows: list[dict[str, Any]] = []
    for fund in funds:
        fund_rows, unpriced = E.estimated_rows(history, holdings, closes, needed, fund.code, fund.ter_pct, run_date, captured_at_utc)
        if unpriced:
            warn(f"{fund.code}: no price for {', '.join(unpriced)}; treated as zero return in the NAV estimate. Add them to config/ticker_map.csv.")
        for row in fund_rows:
            print(f"{fund.code}: estimated NAV {row['nav_zac']} ({row['nav_date']})")
        rows.extend(fund_rows)
    return rows


def main() -> None:
    captured_at_utc = utc_now_iso()
    history = read_csv_if_exists(NAV_HISTORY_PATH)
    rows: list[dict[str, Any]] = []
    missing: list[Fund] = []
    for fund in configured_funds():
        try:
            observation = fetch_and_parse(fund, captured_at_utc)
        except Exception as exc:
            warn(f"{fund.code}: failed to fetch the instrument page ({exc}); estimating NAV instead")
            missing.append(fund)
            continue
        if observation is None:
            warn(f"{fund.code}: no 'Price / NAV' field on {fund.instrument_page}; estimating NAV from holdings instead")
            missing.append(fund)
            continue
        reference = last_known_nav_zac(history, fund.code)
        reconciled = reconcile_zac_scale(observation["nav_zac"], reference)
        if reconciled != observation["nav_zac"]:
            print(f"{fund.code}: corrected apparent ZAC/ZAR scale mismatch ({observation['nav_zac']} -> {reconciled})")
            observation["nav_zac"] = reconciled
        rows.append(observation)
        print(f"{fund.code}: captured NAV {observation['nav_zac']} ({observation['nav_date']})")

    rows.extend(estimate_missing(missing, history, captured_at_utc))
    if not rows:
        print("No NAV observations captured.")
        return

    write_csv(merge_nav_rows(history, rows), NAV_HISTORY_PATH)
    print(f"Wrote {NAV_HISTORY_PATH} with {len(rows)} new row(s).")


if __name__ == "__main__":
    main()
