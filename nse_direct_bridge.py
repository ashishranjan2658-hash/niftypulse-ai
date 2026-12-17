"""
NiftyPulse AI — 100% Broker-Free NSE Live Feed & Multi-Factor Bridge
--------------------------------------------------------------------
Zero broker login. Zero API keys.
Continuously fetches:
  1. NSE India Public Endpoints:
     - Nifty 50, Nifty Bank, India VIX
     - Top-10 NSE Heavyweights & Nifty 50 Advance/Decline breadth
     - Live Weekly Nifty Option Chain (ATM +/- 4 CE/PE OI, Chg OI, LTP, PCR)
  2. Global & Macro Cues (Yahoo Finance Public Chart API):
     - Nasdaq/S&P Futures, USD/INR, Brent Crude
     - Automatic Yahoo fallback for Nifty/BankNifty/VIX if NSE rate-limits
  3. Indian Market News & Event Shock Filter (Public RSS):
     - Detects high-impact RBI/Macro/Geopolitical shock headlines

Runs on Windows, Mac, Linux, or directly on Android via Termux.
Note: Decision-support tool only. Options trading involves market risk.
"""

import os
import re
import time
import threading
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse

BASE_DIR = Path(__file__).resolve().parent
POLL_INTERVAL_SEC = int(os.getenv("POLL_INTERVAL_SEC", "15"))

NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/option-chain",
}

HEAVYWEIGHTS_META = [
    {"sym": "HDFCBANK", "weight": 11.09},
    {"sym": "ICICIBANK", "weight": 9.99},
    {"sym": "RELIANCE", "weight": 7.65},
    {"sym": "BHARTIARTL", "weight": 5.40},
    {"sym": "LT", "weight": 4.07},
    {"sym": "SBIN", "weight": 3.98},
    {"sym": "INFY", "weight": 3.46},
    {"sym": "AXISBANK", "weight": 3.31},
    {"sym": "KOTAKBANK", "weight": 3.12},
    {"sym": "M&M", "weight": 2.59},
]

SHOCK_KEYWORDS = (
    "rbi", "rate hike", "emergency", "crash", "circuit", "war", "missile",
    "sanction", "tariff", "inflation shock", "sebi ban", "flash crash"
)

app = FastAPI(title="NiftyPulse AI — Broker-Free NSE Direct Bridge")


class BrokerFreeStore:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.connected = False
        self.source = "INITIALIZING"
        self.last_tick: Optional[str] = None
        self.spot = 25660.25
        self.prev_close = 25666.70
        self.bank_nifty = 63579.75
        self.bank_nifty_prev = 63250.95
        self.vix = 14.14
        self.vix_prev = 14.58
        self.advances = 28
        self.declines = 22
        self.heavyweights = [
            {"sym": h["sym"], "weight": h["weight"], "chg": 0.0}
            for h in HEAVYWEIGHTS_META
        ]
        self.option_chain: List[Dict[str, Any]] = []
        self.pcr = 1.00
        self.macro = {
            "usFuturesPct": 0.0,
            "usdInrChg": 0.0,
            "brentChg": 0.0,
            "fiiFlowCr": 0,
        }
        self.news = {
            "shock": False,
            "headline": "Connecting to live NSE & Indian market feeds...",
        }

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "connected": self.connected,
                "source": self.source,
                "lastTick": self.last_tick,
                "spot": round(self.spot, 2),
                "prevClose": round(self.prev_close, 2),
                "bankNifty": round(self.bank_nifty, 2),
                "bankNiftyPrev": round(self.bank_nifty_prev, 2),
                "vix": round(self.vix, 2),
                "vixPrev": round(self.vix_prev, 2),
                "advances": self.advances,
                "declines": self.declines,
                "heavyweights": list(self.heavyweights),
                "optionChain": list(self.option_chain),
                "pcr": self.pcr,
                "macro": dict(self.macro),
                "news": dict(self.news),
            }


store = BrokerFreeStore()


def create_nse_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update(NSE_HEADERS)
    try:
        sess.get("https://www.nseindia.com", timeout=10)
        time.sleep(0.5)
        sess.get("https://www.nseindia.com/option-chain", timeout=10)
    except Exception:
        pass
    return sess


def fetch_yahoo_quote(symbol: str) -> Optional[Dict[str, float]]:
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1m&range=1d"
    try:
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
        if r.status_code != 200:
            return None
        meta = r.json()["chart"]["result"][0]["meta"]
        price = float(meta.get("regularMarketPrice", 0))
        prev = float(meta.get("chartPreviousClose") or meta.get("previousClose") or price)
        chg_pct = ((price - prev) / prev * 100.0) if prev else 0.0
        return {"price": price, "prev": prev, "chgPct": round(chg_pct, 2)}
    except Exception:
        return None


def poll_global_and_news() -> None:
    """Runs every ~60s for Global Cues + Indian Market News Shock Filter."""
    while True:
        try:
            nq = fetch_yahoo_quote("NQ=F")
            inr = fetch_yahoo_quote("INR=X")
            brent = fetch_yahoo_quote("BZ=F")
            with store.lock:
                if nq:
                    store.macro["usFuturesPct"] = nq["chgPct"]
                if inr:
                    store.macro["usdInrChg"] = inr["chgPct"]
                if brent:
                    store.macro["brentChg"] = brent["chgPct"]

            # Public Indian markets RSS headline check
            rss_url = "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"
            resp = requests.get(rss_url, headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
            if resp.status_code == 200:
                root = ET.fromstring(resp.content)
                titles = [
                    (item.findtext("title") or "").strip()
                    for item in root.findall(".//item")[:8]
                ]
                shock_hit = None
                for t in titles:
                    low = t.lower()
                    if any(k in low for k in SHOCK_KEYWORDS):
                        shock_hit = t
                        break
                with store.lock:
                    if shock_hit:
                        store.news = {"shock": True, "headline": f"SHOCK ALERT: {shock_hit}"}
                    elif titles:
                        store.news = {"shock": False, "headline": titles[0]}
        except Exception:
            pass
        time.sleep(60)


def poll_nse_loop() -> None:
    """Continuously polls NSE public APIs with automatic cookie refresh + Yahoo fallback."""
    sess = create_nse_session()
    hw_weight_map = {h["sym"]: h["weight"] for h in HEAVYWEIGHTS_META}

    while True:
        got_nse = False
        try:
            # 1. All Indices (Nifty 50, Bank Nifty, India VIX)
            r_idx = sess.get("https://www.nseindia.com/api/allIndices", timeout=10)
            if r_idx.status_code in (401, 403):
                sess = create_nse_session()
                r_idx = sess.get("https://www.nseindia.com/api/allIndices", timeout=10)

            if r_idx.status_code == 200:
                idx_list = r_idx.json().get("data", [])
                with store.lock:
                    for row in idx_list:
                        name = row.get("index", "")
                        if name == "NIFTY 50":
                            store.spot = float(row.get("last", store.spot))
                            store.prev_close = float(row.get("previousClose", store.prev_close))
                            got_nse = True
                        elif name == "NIFTY BANK":
                            store.bank_nifty = float(row.get("last", store.bank_nifty))
                            store.bank_nifty_prev = float(row.get("previousClose", store.bank_nifty_prev))
                        elif name == "INDIA VIX":
                            store.vix = float(row.get("last", store.vix))
                            store.vix_prev = float(row.get("previousClose", store.vix_prev))

            # 2. Nifty 50 Heavyweights & Breadth
            r_eq = sess.get(
                "https://www.nseindia.com/api/equity-stockIndices?index=NIFTY%2050",
                timeout=10,
            )
            if r_eq.status_code == 200:
                payload = r_eq.json()
                adv_info = payload.get("advance", {})
                rows = payload.get("data", [])
                hw_map: Dict[str, float] = {}
                for row in rows:
                    sym = row.get("symbol", "")
                    if sym in hw_weight_map:
                        hw_map[sym] = round(float(row.get("pChange", 0.0)), 2)
                with store.lock:
                    if adv_info.get("advances") is not None:
                        store.advances = int(adv_info.get("advances", 25))
                        store.declines = int(adv_info.get("declines", 25))
                    if hw_map:
                        store.heavyweights = [
                            {"sym": h["sym"], "weight": h["weight"], "chg": hw_map.get(h["sym"], 0.0)}
                            for h in HEAVYWEIGHTS_META
                        ]

            # 3. Weekly Nifty Option Chain (ATM +/- 4 Strikes)
            r_oc = sess.get(
                "https://www.nseindia.com/api/option-chain-indices?symbol=NIFTY",
                timeout=12,
            )
            if r_oc.status_code == 200:
                oc_json = r_oc.json()
                records = oc_json.get("records", {})
                expiries = records.get("expiryDates", [])
                nearest_exp = expiries[0] if expiries else None
                underlying = float(records.get("underlyingValue", store.spot) or store.spot)
                atm = int(round(underlying / 50.0) * 50)
                target_strikes = {atm + offset * 50 for offset in range(-4, 5)}

                chain_rows: List[Dict[str, Any]] = []
                total_call_oi = 0.0
                total_put_oi = 0.0
                for item in records.get("data", []):
                    if nearest_exp and item.get("expiryDate") != nearest_exp:
                        continue
                    strike = int(item.get("strikePrice", 0))
                    if strike not in target_strikes:
                        continue
                    ce = item.get("CE") or {}
                    pe = item.get("PE") or {}
                    c_oi = round(float(ce.get("openInterest", 0)) / 100000.0, 2)
                    c_chg = round(float(ce.get("changeinOpenInterest", 0)) / 100000.0, 2)
                    p_oi = round(float(pe.get("openInterest", 0)) / 100000.0, 2)
                    p_chg = round(float(pe.get("changeinOpenInterest", 0)) / 100000.0, 2)
                    total_call_oi += c_oi
                    total_put_oi += p_oi
                    chain_rows.append({
                        "strike": strike,
                        "isAtm": strike == atm,
                        "callOI": c_oi,
                        "callChg": c_chg,
                        "ceLtp": round(float(ce.get("lastPrice", 0)), 2),
                        "peLtp": round(float(pe.get("lastPrice", 0)), 2),
                        "putChg": p_chg,
                        "putOI": p_oi,
                    })

                if chain_rows:
                    chain_rows.sort(key=lambda x: x["strike"])
                    with store.lock:
                        store.option_chain = chain_rows
                        store.pcr = round(total_put_oi / total_call_oi, 2) if total_call_oi > 0 else 1.0
                        got_nse = True

        except Exception:
            sess = create_nse_session()

        if got_nse:
            with store.lock:
                store.connected = True
                store.source = "NSE DIRECT"
                store.last_tick = datetime.now().strftime("%H:%M:%S IST")
        else:
            # Automatic Broker-Free Yahoo Finance Backup if NSE temporarily rate-limits
            n_q = fetch_yahoo_quote("^NSEI")
            bn_q = fetch_yahoo_quote("^NSEBANK")
            v_q = fetch_yahoo_quote("^INDIAVIX")
            if n_q:
                with store.lock:
                    store.spot = n_q["price"]
                    store.prev_close = n_q["prev"]
                    if bn_q:
                        store.bank_nifty = bn_q["price"]
                        store.bank_nifty_prev = bn_q["prev"]
                    if v_q:
                        store.vix = v_q["price"]
                        store.vix_prev = v_q["prev"]
                    store.connected = True
                    store.source = "YAHOO BACKUP"
                    store.last_tick = datetime.now().strftime("%H:%M:%S IST")

        time.sleep(POLL_INTERVAL_SEC)


@app.on_event("startup")
def on_startup():
    threading.Thread(target=poll_nse_loop, daemon=True).start()
    threading.Thread(target=poll_global_and_news, daemon=True).start()


@app.get("/api/live-snapshot")
def api_live_snapshot():
    return JSONResponse(store.snapshot())


@app.get("/manifest.json")
def get_manifest():
    return FileResponse(BASE_DIR / "manifest.json", media_type="application/manifest+json")


@app.get("/icon-192.png")
def get_icon_192():
    return FileResponse(BASE_DIR / "icon-192.png", media_type="image/png")


@app.get("/icon-512.png")
def get_icon_512():
    return FileResponse(BASE_DIR / "icon-512.png", media_type="image/png")


@app.get("/sw.js")
def get_sw():
    return FileResponse(BASE_DIR / "sw.js", media_type="application/javascript")


@app.get("/")
def get_index():
    return FileResponse(BASE_DIR / "index.html", media_type="text/html")


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
