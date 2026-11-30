from datetime import date

import pandas as pd
import pytest

from scripts import estimate_nav as E
from scripts.fetch_nav import merge_nav_rows, parse_nav_observation


def holdings(rows):
    return pd.DataFrame(rows, columns=["fund_code", "snapshot_date", "instrument", "currency", "weight"])


def nav_history(rows):
    return pd.DataFrame(rows, columns=["fund_code", "nav_zac", "nav_date", "source_url", "captured_at_utc", "nav_type"])


def test_cash_currency() -> None:
    assert E.cash_currency("INAV - USD.CASH") == "USD"
    assert E.cash_currency("INAV - ZAR.CASH") == "ZAR"
    assert E.cash_currency("NVIDIA CORP") is None


def test_nav_date_is_business_day_after_price_date() -> None:
    assert E.nav_date_for_price_date(pd.Timestamp("2026-11-27")) == pd.Timestamp("2026-11-30")  # Fri -> Mon
    assert E.price_date_for_nav_date(pd.Timestamp("2026-11-30")) == pd.Timestamp("2026-11-27")
    assert E.last_complete_price_date(date(2026, 11, 30)) == pd.Timestamp("2026-11-27")


def test_anchor_skips_weekend_repeats_and_uses_latest() -> None:
    hist = nav_history(
        [
            ["EASYGE", 1000.0, "2026-11-19", "p", "2026-11-19T18:00:00Z", "published"],
            ["EASYGE", 1010.0, "2026-11-20", "p", "2026-11-20T18:00:00Z", "published"],
            ["EASYGE", 1010.0, "2026-11-21", "p", "2026-11-21T18:00:00Z", "published"],  # Saturday
            ["EASYAI", 5000.0, "2026-11-20", "p", "2026-11-20T18:00:00Z", "published"],
        ]
    )
    assert E.anchor_for_fund(hist, "EASYGE") == (pd.Timestamp("2026-11-20"), 1010.0)
    assert E.anchor_for_fund(hist, "EASYBF") is None


def test_zar_returns_converts_fx_and_prices_cash() -> None:
    days = pd.bdate_range("2026-11-23", "2026-11-24")
    closes = pd.DataFrame({"NVDA": [100.0, 110.0], "ZAR=X": [17.0, 18.7], "CPI.JO": [1000.0, 990.0]}, index=days)
    instruments = {
        "NVIDIA CORP": E.Instrument("NVIDIA CORP", "NVDA", "USD"),
        "INAV - USD.CASH": E.Instrument("INAV - USD.CASH", None, "USD"),
        "INAV - ZAR.CASH": E.Instrument("INAV - ZAR.CASH", None, "ZAR"),
        "CAPITEC": E.Instrument("CAPITEC", "CPI.JO", "ZAR"),
        "MYSTERY": E.Instrument("MYSTERY", None, "USD"),
    }
    r, unpriced = E.zar_returns(closes, instruments, days)
    day = days[1]
    assert r.loc[day, "NVIDIA CORP"] == pytest.approx(1.1 * 1.1 - 1)
    assert r.loc[day, "INAV - USD.CASH"] == pytest.approx(0.1)
    assert r.loc[day, "INAV - ZAR.CASH"] == 0.0
    assert r.loc[day, "CAPITEC"] == pytest.approx(-0.01)
    assert r.loc[day, "MYSTERY"] == 0.0
    assert unpriced == ["MYSTERY"]
    assert (r.loc[days[0]] == 0).all()


def test_zar_returns_keeps_real_move_through_zac_zar_scale_flip() -> None:
    days = pd.bdate_range("2026-11-23", "2026-11-25")
    closes = pd.DataFrame({"EASYGE.JO": [12.5, 1225.0, 12.25]}, index=days)
    r, _ = E.zar_returns(closes, {"EGE": E.Instrument("EGE", "EASYGE.JO", "ZAR")}, days)
    assert r["EGE"].tolist() == pytest.approx([0.0, -0.02, 0.0])


def test_estimate_path_uses_pcf_dated_same_day_and_fee() -> None:
    days = pd.bdate_range("2026-11-20", "2026-11-24")
    returns = pd.DataFrame({"A": [0.0, 0.10, 0.0], "B": [0.0, 0.0, -0.10]}, index=days)
    # The 23 Nov file holds only A, the 24 Nov file only B.
    weights = pd.DataFrame({"A": [100.0, 0.0], "B": [0.0, 100.0]}, index=pd.to_datetime(["2026-11-23", "2026-11-24"]))
    path = E.estimate_path(pd.Timestamp("2026-11-20"), 1000.0, weights, returns, ter_pct=0.0)
    assert [d.date().isoformat() for d, _ in path] == ["2026-11-23", "2026-11-24"]
    assert path[0][1] == pytest.approx(1100.0)
    assert path[1][1] == pytest.approx(990.0)

    with_fee = E.estimate_path(pd.Timestamp("2026-11-20"), 1000.0, weights, returns, ter_pct=2.52)
    assert with_fee[0][1] == pytest.approx(1100.0 * (1 - 0.0252 / 252))


def test_estimated_rows_continue_from_latest_nav_and_date_like_published() -> None:
    hist = nav_history([["EASYGE", 1000.0, "2026-11-20", "p", "2026-11-20T18:00:00Z", "published"]])
    hold = holdings(
        [
            ["EASYGE", "2026-11-19", "NVIDIA CORP", "USD", 50.0],
            ["EASYGE", "2026-11-19", "INAV - ZAR.CASH", "ZAR", 50.0],
            ["EASYGE", "2026-11-20", "NVIDIA CORP", "USD", 50.0],
            ["EASYGE", "2026-11-20", "INAV - ZAR.CASH", "ZAR", 50.0],
        ]
    )
    days = pd.bdate_range("2026-11-18", "2026-11-20")
    closes = pd.DataFrame({"NVDA": [100.0, 100.0, 120.0], "ZAR=X": [17.0, 17.0, 17.0]}, index=days)
    instruments = {
        "NVIDIA CORP": E.Instrument("NVIDIA CORP", "NVDA", "USD"),
        "INAV - ZAR.CASH": E.Instrument("INAV - ZAR.CASH", None, "ZAR"),
    }
    rows, unpriced = E.estimated_rows(hist, hold, closes, instruments, "EASYGE", 0.0, date(2026, 11, 23), "2026-11-23T09:17:00Z")
    # Anchor nav_date 20 Nov reflects 19 Nov closes; 20 Nov closes become nav_date 23 Nov.
    assert rows == [
        {
            "fund_code": "EASYGE",
            "nav_zac": 1100.0,
            "nav_date": "2026-11-23",
            "source_url": E.ESTIMATE_SOURCE,
            "captured_at_utc": "2026-11-23T09:17:00Z",
            "nav_type": "estimated",
        }
    ]
    assert unpriced == []
    # Running again the same day adds nothing new.
    again = merge_nav_rows(hist, rows)
    assert E.estimated_rows(again, hold, closes, instruments, "EASYGE", 0.0, date(2026, 11, 23), "x")[0] == []


def test_instruments_from_config_maps_jse_and_cash() -> None:
    hold = holdings(
        [
            ["EASYBF", "2026-11-20", "CAPITEC LIMITED", "ZAR", 5.0],
            ["EASYGE", "2026-11-20", "KRAKEN ROBOTICS INC", "USD", 1.0],
            ["EASYGE", "2026-11-20", "INAV - EUR.CASH", "EUR", 1.0],
            ["EASYGE", "2026-11-20", "UNKNOWN CO", "USD", 1.0],
        ]
    )
    tm = pd.DataFrame(
        [["CAPITEC LIMITED", "CPI.JO", "ZAR"], ["KRAKEN ROBOTICS INC", "PNG.V", "CAD"]],
        columns=["instrument", "yfinance_ticker", "currency"],
    )
    out = E.instruments_from_config(hold, tm)
    assert out["CAPITEC LIMITED"] == E.Instrument("CAPITEC LIMITED", "CPI.JO", "ZAR")
    assert out["KRAKEN ROBOTICS INC"] == E.Instrument("KRAKEN ROBOTICS INC", "PNG.V", "CAD")
    assert out["INAV - EUR.CASH"] == E.Instrument("INAV - EUR.CASH", None, "EUR")
    assert out["UNKNOWN CO"] == E.Instrument("UNKNOWN CO", None, "USD")
    assert E.tickers_needed(out) == ["CADZAR=X", "CPI.JO", "EURZAR=X", "PNG.V", "ZAR=X"]


def test_redesigned_page_without_nav_field_parses_to_none() -> None:
    html = """
    <h2 class="price-title">Price</h2>
    <p>Prices aren’t available right now. See the latest price on EasyEquities.</p>
    <dl><dt>Fund size</dt><dd>R520.7m as at 30 November 2026</dd></dl>
    """
    assert parse_nav_observation(html, "EASYGE", "https://example", "2026-11-30T09:00:00Z") is None


def test_merge_nav_rows_backfills_nav_type_for_old_rows() -> None:
    old = pd.DataFrame(
        [["EASYGE", 1000.0, "2026-11-20", "p", "2026-11-20T18:00:00Z"]],
        columns=["fund_code", "nav_zac", "nav_date", "source_url", "captured_at_utc"],
    )
    new = [{"fund_code": "EASYGE", "nav_zac": 1010.0, "nav_date": "2026-11-23", "source_url": "e", "captured_at_utc": "t", "nav_type": "estimated"}]
    merged = merge_nav_rows(old, new)
    assert merged["nav_type"].tolist() == ["published", "estimated"]
    assert list(merged.columns) == ["fund_code", "nav_zac", "nav_date", "source_url", "captured_at_utc", "nav_type"]
