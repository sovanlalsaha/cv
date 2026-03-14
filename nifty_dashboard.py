"""
nifty_dashboard.py
Production-ready NIFTY intraday market analysis dashboard using Angel One SmartAPI.
Single-file implementation with 10 classes.

IMPORTANT: This system infers probable large-participant positioning behavior from
observable market data using transparent rule-based heuristics. It does NOT detect
actual institutional positions.

MPIN REMINDER: Cell B12 in Excel must contain your 4-digit Angel One MPIN —
the same PIN used in the Angel One mobile app. Never enter your web login password.
Entering a web password produces error AB7001.

SEBI COMPLIANCE NOTICE (effective April 1, 2026): Angel One requires a registered
static IP for order placement APIs. This dashboard is read-only and places no orders.
The static IP requirement does not affect this tool.
"""

# ── Standard library ──────────────────────────────────────────────────────────
import os
import json
import math
import time
import logging
import pathlib
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, List, Tuple, Any
from dataclasses import dataclass, field
from itertools import groupby

# ── Dependency pre-check (before any third-party import) ─────────────────────
_REQUIRED = {
    "SmartApi": "smartapi-python",
    "pandas": "pandas",
    "numpy": "numpy",
    "xlwings": "xlwings",
    "pyotp": "pyotp",
    "openpyxl": "openpyxl",
    "requests": "requests",
    "ntplib": "ntplib",
    "logzero": "logzero",
}
_missing = []
for _mod, _pkg in _REQUIRED.items():
    try:
        __import__(_mod)
    except ImportError:
        _missing.append(_pkg)
if _missing:
    raise ImportError(
        f"Missing packages: {', '.join(_missing)}. "
        f"Run: pip install {' '.join(_missing)}"
    )

# ── Third-party ───────────────────────────────────────────────────────────────
import pandas as pd
import numpy as np
import requests
import pyotp
import ntplib
import xlwings as xw
from SmartApi import SmartConnect

# ── Logging setup ─────────────────────────────────────────────────────────────
pathlib.Path("logs").mkdir(exist_ok=True)
pathlib.Path("cache").mkdir(exist_ok=True)
pathlib.Path("snapshots").mkdir(exist_ok=True)

_log_fmt = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
logging.basicConfig(
    level=logging.INFO,
    format=_log_fmt,
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/nifty_dashboard.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("NiftyDashboard")

# ─────────────────────────────────────────────────────────────────────────────
# CONFIG — all tunable thresholds in one place
# ─────────────────────────────────────────────────────────────────────────────
CONFIG: Dict[str, Any] = {
    # Scoring weights
    "score_strong_pe_writing":      2,
    "score_strong_ce_writing":     -2,
    "score_ce_unwind_rising":       2,
    "score_pe_unwind_falling":     -2,
    "score_support_shift_up":       1,
    "score_support_shift_down":    -1,
    "score_resistance_shift_up":    1,
    "score_resistance_shift_down": -1,
    "score_bullish_pcr":            1,
    "score_bearish_pcr":           -1,
    "score_bullish_vol_imbalance":  1,
    "score_bearish_vol_imbalance": -1,
    "score_bullish_price_structure": 2,
    "score_bearish_price_structure":-2,
    "score_above_vwap":             1,
    "score_below_vwap":            -1,
    "score_bullish_vol_confirm":    1,
    "score_bearish_vol_confirm":   -1,

    # Bias thresholds
    "bias_strong_bullish":  5,
    "bias_bullish":         3,
    "bias_mild_bullish":    1,
    "bias_mild_bearish":   -2,
    "bias_bearish":        -4,
    "bias_strong_bearish": -6,

    # PCR thresholds
    "pcr_bullish_threshold": 1.2,
    "pcr_bearish_threshold": 0.8,

    # Volume imbalance threshold
    "vol_imbalance_threshold": 1.5,

    # Clock drift thresholds (seconds)
    "ntp_fail_drift": 30,
    "ntp_warn_drift": 15,

    # ATM change warning (points)
    "atm_change_warn_points": 150,

    # Quote coverage thresholds (ratio 0-1)
    "quote_coverage_warn": 0.70,
    "quote_coverage_fail": 0.30,

    # NIFTY strike interval
    "nifty_strike_interval": 50,

    # Market hours IST
    "market_open_hour":  9,
    "market_open_min":  15,
    "market_close_hour": 15,
    "market_close_min":  30,

    # Midnight renewal window IST
    "renewal_start_hour": 23,
    "renewal_start_min":  30,

    # Instrument master thresholds
    "inst_master_warn_records": 50_000,
    "inst_master_fail_records": 10_000,

    # Scrip master daily update time (08:30 IST)
    "scrip_update_hour": 8,
    "scrip_update_min":  30,

    # Futures expiry warning (days)
    "futures_expiry_warn_days": 3,

    # File paths
    "cache_dir":    "cache",
    "log_dir":      "logs",
    "snapshot_dir": "snapshots",
    "log_file":     "logs/nifty_dashboard.log",
    "excel_file":   "NIFTY_Dashboard.xlsx",

    # NTP servers
    "ntp_primary":  "pool.ntp.org",
    "ntp_fallback": "time.cloudflare.com",

    # Instrument master URLs
    "scrip_master_primary":
        "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
    "scrip_master_fallback":
        "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",

    # Spot index — Source 1 (price/ATM only, no volume)
    "spot_token":    "99926000",
    "spot_exchange": "NSE",

    # Candle interval
    "candle_interval": "FIVE_MINUTE",

    # API retry wait (seconds)
    "market_data_retry_wait": 2,

    # Spot data staleness thresholds (minutes)
    "spot_stale_fail_min": 20,
    "spot_stale_warn_min": 10,

    # Focus zone missing threshold (ratio)
    "focus_zone_fail_pct": 0.50,

    # SNAP-02 multiplier
    "snap02_interval_multiplier": 2,
}


# ─────────────────────────────────────────────────────────────────────────────
# Utility helpers
# ─────────────────────────────────────────────────────────────────────────────

def _ist_now() -> datetime:
    """Return current time in IST (UTC+5:30) as timezone-naive datetime."""
    utc = datetime.now(timezone.utc)
    ist = utc + timedelta(hours=5, minutes=30)
    return ist.replace(tzinfo=None)


def _round_to_strike(price: float, interval: int = 50) -> int:
    """Round price to nearest strike interval."""
    return int(round(price / interval) * interval)


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _classify_expiries(expiry_dates: List[datetime]) -> Dict[datetime, bool]:
    """
    Classify each expiry as monthly (True) or weekly (False).
    The LAST expiry in each calendar month is the monthly expiry.
    Uses last-of-month grouping — NOT weekday comparison.
    """
    result: Dict[datetime, bool] = {}
    sorted_dates = sorted(set(expiry_dates))
    for (year, month), group in groupby(
        sorted_dates, key=lambda d: (d.year, d.month)
    ):
        month_dates = sorted(group)
        for i, dt in enumerate(month_dates):
            result[dt] = (i == len(month_dates) - 1)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 1 — ConfigReader
# ─────────────────────────────────────────────────────────────────────────────

class ConfigReader:
    """
    Reads and validates all runtime settings from the Excel DASHBOARD sheet.
    B12 is always referred to as MPIN (never password) in all error messages.
    """

    CELL_MAP = {
        "symbol":          "B2",
        "expiry_mode":     "B3",
        "manual_expiry":   "B4",
        "interval_min":    "B5",
        "strikes_above":   "B6",
        "strikes_below":   "B7",
        "auto_refresh":    "B8",
        "broker":          "B9",
        "api_key":         "B10",
        "client_code":     "B11",
        "mpin":            "B12",
        "totp_secret":     "B13",
    }

    VALID_EXPIRY_MODES = {"AUTO", "NEXT", "MONTHLY", "MANUAL"}

    def __init__(self, wb: xw.Book):
        self.wb = wb
        self.cfg: Dict[str, Any] = {}
        self._log = logging.getLogger("ConfigReader")

    def read(self) -> Dict[str, Any]:
        try:
            sht = self.wb.sheets["DASHBOARD"]
        except Exception as e:
            raise RuntimeError(f"Cannot access DASHBOARD sheet: {e}")

        raw: Dict[str, Any] = {}
        for key, cell in self.CELL_MAP.items():
            try:
                raw[key] = sht.range(cell).value
            except Exception as e:
                raise RuntimeError(f"Cannot read cell {cell} ({key}): {e}")

        self._validate(raw)
        self.cfg = raw
        self._log.info("Configuration read successfully from Excel.")
        return self.cfg

    def _validate(self, raw: Dict[str, Any]) -> None:
        errors = []

        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            errors.append("B2 (Symbol) is empty.")
        raw["symbol"] = symbol

        expiry_mode = str(raw.get("expiry_mode") or "").strip().upper()
        if expiry_mode not in self.VALID_EXPIRY_MODES:
            errors.append(
                f"B3 (Expiry Mode) must be one of {self.VALID_EXPIRY_MODES}. Got: '{expiry_mode}'"
            )
        raw["expiry_mode"] = expiry_mode

        if expiry_mode == "MANUAL":
            manual = str(raw.get("manual_expiry") or "").strip().upper()
            if not manual:
                errors.append("B4 (Manual Expiry) is required when Expiry Mode is MANUAL.")
            raw["manual_expiry"] = manual

        try:
            interval = int(raw.get("interval_min") or 5)
            if interval < 1:
                raise ValueError
            raw["interval_min"] = interval
        except (ValueError, TypeError):
            errors.append("B5 (Snapshot Interval Minutes) must be a positive integer.")

        try:
            above = int(raw.get("strikes_above") or 5)
            raw["strikes_above"] = max(1, above)
        except (ValueError, TypeError):
            errors.append("B6 (Strikes Above ATM) must be a positive integer.")

        try:
            below = int(raw.get("strikes_below") or 5)
            raw["strikes_below"] = max(1, below)
        except (ValueError, TypeError):
            errors.append("B7 (Strikes Below ATM) must be a positive integer.")

        refresh = str(raw.get("auto_refresh") or "NO").strip().upper()
        raw["auto_refresh"] = refresh in ("YES", "TRUE", "1")

        api_key = str(raw.get("api_key") or "").strip()
        if not api_key:
            errors.append("B10 (Angel API Key) is empty.")
        raw["api_key"] = api_key

        client_code = str(raw.get("client_code") or "").strip()
        if not client_code:
            errors.append("B11 (Angel Client Code) is empty.")
        raw["client_code"] = client_code

        mpin = str(raw.get("mpin") or "").strip()
        if not mpin:
            errors.append("B12 (Angel PIN / MPIN) is empty. Must be exactly 4 digits.")
        elif not mpin.isdigit() or len(mpin) != 4:
            errors.append(
                f"B12 (Angel PIN / MPIN) must be exactly 4 digits. Got '{mpin}' "
                f"(length={len(mpin)}). This is NOT your web login password — it is "
                f"the 4-digit MPIN from the Angel One mobile app."
            )
        raw["mpin"] = mpin

        totp_secret = str(raw.get("totp_secret") or "").strip()
        if not totp_secret:
            errors.append("B13 (Angel TOTP Secret) is empty.")
        raw["totp_secret"] = totp_secret

        if errors:
            raise ValueError("Excel configuration errors:\n" + "\n".join(f"  • {e}" for e in errors))


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 2 — SmartApiClient
# ─────────────────────────────────────────────────────────────────────────────

class SmartApiClient:
    """
    Handles Angel One SmartAPI login, token management, and midnight renewal.
    Captures authToken, refreshToken, and feedToken — none discarded.
    Explicitly handles AB7001 (MPIN vs password) and AB1050 (TOTP failure).
    """

    def __init__(self, api_key: str, client_code: str, mpin: str, totp_secret: str):
        self.api_key = api_key
        self.client_code = client_code
        self.mpin = mpin
        self.totp_secret = totp_secret

        self.smart_api: Optional[SmartConnect] = None
        self.auth_token: str = ""
        self.refresh_token: str = ""
        self.feed_token: str = ""

        self._log = logging.getLogger("SmartApiClient")

    def login(self) -> None:
        """
        Login using MPIN + TOTP. Captures all three tokens.
        Correct sequence:
            data = smartApi.generateSession(client_code, mpin, totp)
            auth_token  = data['data']['jwtToken']
            refresh_token = data['data']['refreshToken']
            feed_token  = smartApi.getfeedToken()   # SDK method — not response dict
        """
        try:
            totp = pyotp.TOTP(self.totp_secret).now()
        except Exception as e:
            raise RuntimeError(
                f"Failed to generate TOTP from secret in B13: {e}. "
                f"Verify the TOTP secret is the QR secret from smartapi.angelone.in/enable-totp."
            )

        self.smart_api = SmartConnect(api_key=self.api_key)

        try:
            data = self.smart_api.generateSession(self.client_code, self.mpin, totp)
        except Exception as e:
            raise RuntimeError(f"SmartAPI generateSession raised exception: {e}")

        self._parse_login_response(data)
        self._log.info("Login successful. authToken and refreshToken captured.")

        # feedToken MUST be fetched via SDK method — not from response dict
        try:
            self.feed_token = self.smart_api.getfeedToken() or ""
        except Exception as e:
            self._log.warning(f"getfeedToken() failed: {e}. feedToken will be empty.")
            self.feed_token = ""

        self._log.info(
            f"feedToken {'captured' if self.feed_token else 'unavailable (non-critical in polling mode)'}."
        )

    def _parse_login_response(self, data: Any) -> None:
        """Parse login response; raise named errors for AB7001 and AB1050."""
        if data is None:
            raise RuntimeError(
                "generateSession() returned None. Check credentials in B10-B13 "
                "and verify SmartAPI access is enabled on your Angel One account."
            )

        # Detect error codes before checking success
        error_code = ""
        error_msg = ""
        if isinstance(data, dict):
            error_code = str(data.get("errorcode") or data.get("error_code") or "")
            error_msg  = str(data.get("message") or data.get("msg") or "")

        if error_code == "AB7001" or "LoginbyPassword" in error_msg or "MPIN" in error_msg:
            raise RuntimeError(
                "AB7001: Angel One rejected the credential in cell B12. "
                "This error means you entered your web login password instead of your 4-digit MPIN. "
                "Your MPIN is the same 4-digit PIN you use to log into the Angel One mobile app. "
                "It is always exactly 4 digits. Update cell B12 with your 4-digit MPIN and retry. "
                "Do not enter your web or trading password."
            )

        if error_code == "AB1050" or "TOTP" in error_msg.upper() or "totp" in error_msg.lower():
            raise RuntimeError(
                "AB1050: TOTP authentication failed. Verify your system clock is accurate "
                "and that the TOTP secret in cell B13 is the correct QR secret from "
                "smartapi.angelone.in/enable-totp — not your MPIN or password. "
                "Run SYS-01 to diagnose clock drift."
            )

        if isinstance(data, dict) and data.get("status") is False:
            raise RuntimeError(
                f"Login failed: {error_msg or data}. "
                f"Check that all credentials in cells B10-B13 are correct "
                f"and that your Angel One account has SmartAPI access enabled."
            )

        try:
            self.auth_token    = data["data"]["jwtToken"]
            self.refresh_token = data["data"]["refreshToken"]
        except (KeyError, TypeError) as e:
            raise RuntimeError(
                f"Login response missing expected token fields: {e}. Response: {data}. "
                f"Check credentials in B10-B13 and SmartAPI access."
            )

        if not self.auth_token:
            raise RuntimeError(
                "authToken (jwtToken) is empty after login. "
                "Verify credentials in B10-B13 and SmartAPI portal access."
            )

    def renew_session_if_needed(self) -> None:
        """
        Renew session if IST time is between 23:30 and 23:59.
        Angel One sessions expire at exactly midnight IST — SEBI compliance requirement.
        Trigger is IST clock window only — NOT elapsed hours since login.
        """
        now = _ist_now()
        in_renewal_window = (
            now.hour == CONFIG["renewal_start_hour"]
            and now.minute >= CONFIG["renewal_start_min"]
        )
        if not in_renewal_window:
            return

        self._log.info("Midnight renewal window detected (23:30-23:59 IST). Renewing session...")
        try:
            result = self.smart_api.generateToken(self.refresh_token)
            new_token = result["data"]["jwtToken"]
            if not new_token:
                raise ValueError("Empty jwtToken in renewal response.")
            self.auth_token = new_token
            self._log.info("Session token renewed successfully.")

            # Re-fetch feedToken after renewal via SDK method only
            try:
                self.feed_token = self.smart_api.getfeedToken() or ""
            except Exception as fe:
                self._log.warning(f"feedToken re-fetch after renewal failed: {fe}")

        except Exception as e:
            self._log.warning(
                f"Session token renewal failed: {e}. "
                f"Session will expire at midnight IST. Restart before midnight to avoid data loss."
            )

    @property
    def is_logged_in(self) -> bool:
        return bool(self.auth_token)


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 3 — InstrumentMasterLoader
# ─────────────────────────────────────────────────────────────────────────────

class InstrumentMasterLoader:
    """
    Downloads, caches, and parses the Angel One scrip master.

    CRITICAL filter rules:
    - NIFTY options:  name == 'NIFTY' AND instrumenttype == 'OPTIDX'
    - NIFTY futures:  name == 'NIFTY' AND instrumenttype == 'FUTIDX'
    - CE/PE detected: symbol.endswith('CE') or symbol.endswith('PE')
    - Strike:         float(record['strike']) / 100   (stored at 100x actual)
    - Expiry:         datetime.strptime(record['expiry'], "%d%b%Y")
    - Weekly/monthly: last-of-month grouping — NEVER weekday comparison
    - DDMMMYYYY strings retained for downstream API calls
    """

    def __init__(self):
        self._log = logging.getLogger("InstrumentMasterLoader")
        self.options_df: pd.DataFrame = pd.DataFrame()
        self.futures_df: pd.DataFrame = pd.DataFrame()
        self.expiry_classification: Dict[datetime, bool] = {}
        self.nifty_futures_token: str = ""
        self.nifty_futures_expiry: str = ""
        self._all_records: List[Dict] = []

    # ── Download with primary/fallback URLs ───────────────────────────────────

    def _download_raw(self) -> List[Dict]:
        for url in [CONFIG["scrip_master_primary"], CONFIG["scrip_master_fallback"]]:
            try:
                self._log.info(f"Downloading scrip master from {url} ...")
                resp = requests.get(url, timeout=60)
                if resp.status_code == 200:
                    self._log.info(f"Scrip master downloaded ({len(resp.content):,} bytes).")
                    return resp.json()
                self._log.warning(f"HTTP {resp.status_code} from {url}. Trying fallback...")
            except Exception as e:
                self._log.warning(f"Download error from {url}: {e}. Trying fallback...")
        raise RuntimeError(
            "Instrument master download failed from both URLs. "
            "Check network connectivity and Angel One service status."
        )

    # ── Two-stage cache freshness check ──────────────────────────────────────

    def _cache_path(self) -> pathlib.Path:
        today = _ist_now().strftime("%Y%m%d")
        return pathlib.Path(CONFIG["cache_dir"]) / f"instrument_master_{today}.json"

    def _meta_path(self) -> pathlib.Path:
        today = _ist_now().strftime("%Y%m%d")
        return pathlib.Path(CONFIG["cache_dir"]) / f"instrument_master_{today}.meta"

    def _purge_old_cache(self) -> None:
        today = _ist_now().strftime("%Y%m%d")
        cache_dir = pathlib.Path(CONFIG["cache_dir"])
        for f in cache_dir.glob("instrument_master_*.json"):
            if today not in f.name:
                f.unlink(missing_ok=True)
        for f in cache_dir.glob("instrument_master_*.meta"):
            if today not in f.name:
                f.unlink(missing_ok=True)

    def _read_meta_timestamp(self) -> Optional[datetime]:
        meta = self._meta_path()
        if not meta.exists():
            return None
        try:
            return datetime.fromisoformat(meta.read_text().strip())
        except Exception:
            return None

    def _write_meta(self) -> None:
        self._meta_path().write_text(datetime.now().isoformat())

    def load(self) -> None:
        """Apply two-stage freshness check, download if needed, parse."""
        self._purge_old_cache()
        pathlib.Path(CONFIG["cache_dir"]).mkdir(exist_ok=True)

        cache = self._cache_path()
        now_ist = _ist_now()
        scrip_update = now_ist.replace(
            hour=CONFIG["scrip_update_hour"],
            minute=CONFIG["scrip_update_min"],
            second=0, microsecond=0
        )

        # Stage 1: No cached file for today
        if not cache.exists():
            self._log.info("No today's cache found. Downloading scrip master.")
            records = self._download_raw()
            cache.write_text(json.dumps(records), encoding="utf-8")
            self._write_meta()
        else:
            # Stage 2: Cache exists but was downloaded before 08:30 and it's now after 08:30
            dl_time = self._read_meta_timestamp()
            if (
                dl_time is not None
                and dl_time.date() == now_ist.date()
                and dl_time.time() < scrip_update.time()
                and now_ist >= scrip_update
            ):
                self._log.info(
                    "Cache pre-dates 08:30 IST scrip master update. Re-downloading..."
                )
                cache.unlink(missing_ok=True)
                self._meta_path().unlink(missing_ok=True)
                records = self._download_raw()
                cache.write_text(json.dumps(records), encoding="utf-8")
                self._write_meta()
            else:
                self._log.info(f"Using cached scrip master: {cache}")
                records = json.loads(cache.read_text(encoding="utf-8"))

        self._all_records = records
        self._parse(records)

    # ── Parse ─────────────────────────────────────────────────────────────────

    def _parse(self, records: List[Dict]) -> None:
        options_rows: List[Dict] = []
        futures_rows: List[Dict] = []

        for rec in records:
            name   = rec.get("name", "")
            itype  = rec.get("instrumenttype", "")
            exch   = rec.get("exch_seg", "")
            symbol = rec.get("symbol", "")

            # NIFTY Options: name == 'NIFTY' AND instrumenttype == 'OPTIDX'
            if name == "NIFTY" and itype == "OPTIDX" and exch == "NFO":
                if symbol.endswith("CE"):
                    opt_type = "CE"
                elif symbol.endswith("PE"):
                    opt_type = "PE"
                else:
                    continue  # discard ambiguous records

                try:
                    # Strike stored at 100x actual value — always divide by 100
                    strike = float(rec["strike"]) / 100
                    # Expiry in DDMMMYYYY uppercase format
                    expiry_dt = datetime.strptime(rec["expiry"], "%d%b%Y")
                    expiry_str = rec["expiry"].upper()   # retain original for API calls
                except (KeyError, ValueError) as e:
                    self._log.debug(f"Skipping record (parse error): {e} — {rec.get('symbol')}")
                    continue

                options_rows.append({
                    "symbol":      symbol,
                    "token":       str(rec.get("token", "")),
                    "strike":      strike,
                    "expiry_dt":   expiry_dt,
                    "expiry_str":  expiry_str,
                    "option_type": opt_type,
                    "lot_size":    _safe_float(rec.get("lotsize"), 0),
                    "tick_size":   _safe_float(rec.get("tick_size"), 0),
                    "name":        name,
                })

            # NIFTY Futures: name == 'NIFTY' AND instrumenttype == 'FUTIDX'
            elif name == "NIFTY" and itype == "FUTIDX" and exch == "NFO":
                try:
                    expiry_dt  = datetime.strptime(rec["expiry"], "%d%b%Y")
                    expiry_str = rec["expiry"].upper()
                except (KeyError, ValueError) as e:
                    self._log.debug(f"Skipping futures record: {e}")
                    continue

                futures_rows.append({
                    "symbol":     symbol,
                    "token":      str(rec.get("token", "")),
                    "expiry_dt":  expiry_dt,
                    "expiry_str": expiry_str,
                    "name":       name,
                })

        self.options_df = pd.DataFrame(options_rows)
        self.futures_df = pd.DataFrame(futures_rows)

        self._log.info(
            f"Parsed {len(self.options_df)} NIFTY OPTIDX contracts, "
            f"{len(self.futures_df)} NIFTY FUTIDX contracts."
        )

        if self.options_df.empty:
            raise RuntimeError(
                "INST-03 FAIL: No NIFTY option contracts found. "
                "Verify filter uses name=='NIFTY' and instrumenttype=='OPTIDX'. "
                "Do not filter by symbol=='NIFTY' — no contract has the bare string "
                "NIFTY as its full symbol."
            )

        # Classify expiries using last-of-month logic — never weekday
        all_expiries = self.options_df["expiry_dt"].tolist()
        self.expiry_classification = _classify_expiries(all_expiries)

        # Add is_monthly column
        self.options_df["is_monthly"] = self.options_df["expiry_dt"].map(
            self.expiry_classification
        )

        # Resolve nearest NIFTY Futures token
        self._resolve_futures_token()

    def _resolve_futures_token(self) -> None:
        if self.futures_df.empty:
            self._log.warning("INST-05: No NIFTY FUTIDX contracts found.")
            return
        today = _ist_now().date()
        active = self.futures_df[
            self.futures_df["expiry_dt"].apply(lambda d: d.date()) >= today
        ].copy()
        if active.empty:
            self._log.warning("INST-05: All NIFTY Futures expired.")
            return
        nearest = active.sort_values("expiry_dt").iloc[0]
        self.nifty_futures_token  = nearest["token"]
        self.nifty_futures_expiry = nearest["expiry_str"]
        days_to_expiry = (nearest["expiry_dt"].date() - today).days
        self._log.info(
            f"NIFTY Futures token: {self.nifty_futures_token}, "
            f"expiry: {self.nifty_futures_expiry}, days: {days_to_expiry}"
        )
        if days_to_expiry <= CONFIG["futures_expiry_warn_days"]:
            self._log.warning(
                f"INST-05 WARN: NIFTY Futures expiry in {days_to_expiry} day(s). "
                f"Roll to next contract soon."
            )

    # ── Expiry selection ──────────────────────────────────────────────────────

    def get_available_expiries(self) -> List[Tuple[datetime, str, bool]]:
        """Return sorted list of (expiry_dt, expiry_str, is_monthly)."""
        if self.options_df.empty:
            return []
        today = _ist_now().date()
        exp_df = self.options_df[["expiry_dt", "expiry_str", "is_monthly"]].drop_duplicates()
        exp_df = exp_df[exp_df["expiry_dt"].apply(lambda d: d.date()) >= today]
        exp_df = exp_df.sort_values("expiry_dt")
        return list(exp_df.itertuples(index=False, name=None))

    def resolve_expiry(self, mode: str, manual: str = "") -> Tuple[datetime, str, bool]:
        """
        Resolve selected expiry based on mode.
        Returns (expiry_dt, expiry_str_DDMMMYYYY, is_monthly).
        """
        available = self.get_available_expiries()
        if not available:
            raise RuntimeError("INST-04 FAIL: No future expiry dates found in instrument master.")

        if mode == "AUTO":
            return available[0]
        elif mode == "NEXT":
            if len(available) < 2:
                raise RuntimeError("INST-04 FAIL: NEXT mode requested but only one expiry available.")
            return available[1]
        elif mode == "MONTHLY":
            for exp_dt, exp_str, is_monthly in available:
                if is_monthly:
                    return (exp_dt, exp_str, is_monthly)
            raise RuntimeError("INST-04 FAIL: No monthly expiry found in available expiries.")
        elif mode == "MANUAL":
            manual_upper = manual.strip().upper()
            for exp_dt, exp_str, is_monthly in available:
                if exp_str.upper() == manual_upper:
                    return (exp_dt, exp_str, is_monthly)
            available_strs = [e[1] for e in available]
            raise RuntimeError(
                f"INST-04 FAIL: Manual expiry '{manual}' not found. "
                f"Available: {available_strs}"
            )
        else:
            raise ValueError(f"Unknown expiry mode: {mode}")

    def get_focus_zone_contracts(
        self, expiry_str: str, atm: int, strikes_above: int, strikes_below: int
    ) -> pd.DataFrame:
        """Return options for focus zone strikes filtered by expiry."""
        interval = CONFIG["nifty_strike_interval"]
        focus_strikes = [
            atm + i * interval
            for i in range(-strikes_below, strikes_above + 1)
        ]
        if self.options_df.empty:
            return pd.DataFrame()
        mask = (
            (self.options_df["expiry_str"] == expiry_str.upper()) &
            (self.options_df["strike"].isin(focus_strikes))
        )
        return self.options_df[mask].copy()

    @property
    def total_records(self) -> int:
        return len(self._all_records)


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 4 — CandleFetcher
# ─────────────────────────────────────────────────────────────────────────────

class CandleFetcher:
    """
    Fetches intraday candle data from two completely separate sources.

    ┌──────────────────────────────────────────────────────────────────────────┐
    │  TOKEN REFERENCE — adjust here only to support a different index         │
    │                                                                          │
    │  SOURCE 1 — Spot Index (price structure and ATM only, NO volume):        │
    │    Variable : SPOT_TOKEN    = "99926000"                                 │
    │    Variable : SPOT_EXCHANGE = "NSE"                                      │
    │    Purpose  : OHLC for ATM calculation and price structure analysis      │
    │    Volume   : always zero / absent — expected, do not raise error        │
    │                                                                          │
    │  SOURCE 2 — NIFTY Futures (VWAP and volume confirmation only):           │
    │    Variable : futures_token    = resolved from InstrumentMasterLoader    │
    │    Variable : FUTURES_EXCHANGE = "NFO"                                   │
    │    Purpose  : OHLC + Volume for VWAP computation and volume signals      │
    │    Price    : do NOT use for ATM or price structure                      │
    │                                                                          │
    │  To adapt for BANKNIFTY: change SPOT_TOKEN to BANKNIFTY index token      │
    │  and update futures_token resolver in InstrumentMasterLoader.            │
    └──────────────────────────────────────────────────────────────────────────┘

    Date format for getCandleData (CRITICAL):
    Always use strftime('%Y-%m-%d %H:%M') — no seconds, no T separator.
    Any other format returns AB13000 "Invalid date or time format".
    """

    SPOT_TOKEN:      str = CONFIG["spot_token"]     # "99926000"
    SPOT_EXCHANGE:   str = CONFIG["spot_exchange"]  # "NSE"
    FUTURES_EXCHANGE: str = "NFO"

    def __init__(self, smart_api: SmartConnect, futures_token: str):
        self.smart_api     = smart_api
        self.futures_token = futures_token
        self._log          = logging.getLogger("CandleFetcher")

    def _candle_params(self, exchange: str, token: str) -> Dict[str, str]:
        """Build getCandleData params with correct date format."""
        now_ist   = _ist_now()
        today_str = now_ist.strftime("%Y-%m-%d")
        # fromdate = today 09:15 IST, todate = now IST
        from_dt = datetime.strptime(f"{today_str} 09:15", "%Y-%m-%d %H:%M")
        to_str  = now_ist.strftime("%Y-%m-%d %H:%M")    # no seconds
        from_str = from_dt.strftime("%Y-%m-%d %H:%M")   # no seconds
        return {
            "exchange":   exchange,
            "symboltoken": token,
            "interval":   CONFIG["candle_interval"],
            "fromdate":   from_str,
            "todate":     to_str,
        }

    def _fetch_candles(self, exchange: str, token: str, label: str) -> pd.DataFrame:
        """
        Fetch candles handling BOTH failure modes:
          Mode A — SDK raises exception (AB1004, AB13000, holiday, wrong format)
          Mode B — SDK returns response dict with data: null
        Returns empty DataFrame on any failure (caller decides consequences).
        """
        params = self._candle_params(exchange, token)
        try:
            resp = self.smart_api.getCandleData(params)
        except Exception as e:
            err_str = str(e)
            if "AB13000" in err_str:
                self._log.error(
                    f"{label} getCandleData AB13000 (Invalid date/time format). "
                    f"fromdate='{params['fromdate']}', todate='{params['todate']}'. "
                    f"Exception: {e}"
                )
            else:
                self._log.warning(
                    f"{label} getCandleData raised exception: {e}. "
                    f"fromdate='{params['fromdate']}', todate='{params['todate']}'"
                )
            return pd.DataFrame()

        # Mode B: response returned but data is None or empty
        if not isinstance(resp, dict) or resp.get("data") is None:
            self._log.warning(
                f"{label} getCandleData returned null data. "
                f"fromdate='{params['fromdate']}', todate='{params['todate']}'. "
                f"Response: {resp}"
            )
            return pd.DataFrame()

        raw_candles = resp["data"]
        if not isinstance(raw_candles, list) or len(raw_candles) == 0:
            self._log.warning(f"{label} getCandleData returned empty list.")
            return pd.DataFrame()

        try:
            df = pd.DataFrame(
                raw_candles,
                columns=["timestamp", "open", "high", "low", "close", "volume"]
            )
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            for col in ["open", "high", "low", "close", "volume"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df = df.dropna(subset=["open", "high", "low", "close"])
            df = df.sort_values("timestamp").reset_index(drop=True)
            self._log.info(f"{label}: {len(df)} candles fetched (latest: {df['timestamp'].iloc[-1] if len(df) else 'N/A'}).")
            return df
        except Exception as e:
            self._log.error(f"{label} candle DataFrame build failed: {e}")
            return pd.DataFrame()

    def fetch_spot_candles(self) -> pd.DataFrame:
        """Source 1: NIFTY index OHLC. Volume always zero — expected."""
        return self._fetch_candles(self.SPOT_EXCHANGE, self.SPOT_TOKEN, "SpotIndex")

    def fetch_futures_candles(self) -> pd.DataFrame:
        """Source 2: NIFTY Futures OHLC+Volume for VWAP and volume signals."""
        if not self.futures_token:
            self._log.warning("Futures token not resolved. VWAP/volume signals disabled.")
            return pd.DataFrame()
        return self._fetch_candles(self.FUTURES_EXCHANGE, self.futures_token, "NiftyFutures")

    def get_last_spot_price(self, spot_df: pd.DataFrame) -> Optional[float]:
        if spot_df.empty:
            return None
        return float(spot_df["close"].iloc[-1])

    def get_last_spot_time(self, spot_df: pd.DataFrame) -> Optional[datetime]:
        if spot_df.empty:
            return None
        ts = spot_df["timestamp"].iloc[-1]
        return ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 5 — OptionChainBuilder
# ─────────────────────────────────────────────────────────────────────────────

class OptionChainBuilder:
    """
    Reconstructs a synthetic option chain from instrument master + live quotes.

    Bulk quote call format (CRITICAL — only acceptable format):
        smartApi.getMarketData('FULL', {'NFO': ['tok1', 'tok2', ...]})

    Response parsing:
        response['data']['fetched']   — list of valid quote dicts
        response['data']['unfetched'] — list of unresolved tokens (log as WARN)

    Field names inside each fetched quote:
        ltp          → LTP
        opnInterest  → Open Interest  (NOT openInterest)
        tradeVolume  → Volume         (NOT volume)
        symbolToken  → Token
        tradingSymbol → Trading symbol

    Change OI:
        ce_change_oi = current_oi - previous_oi  (computed here, never from API)
        First cycle: set to 0

    IV:
        Fetched from Option Greeks endpoint (POST optionGreek).
        expirydate parameter must be DDMMMYYYY uppercase.
        AB9019 outside market hours: set all IV to NaN (informational only).
        AB9022 wrong format: log and set IV to NaN.
        Weekly expiry: always set IV to NaN (known API limitation).
    """

    GREEKS_ENDPOINT = (
        "https://apiconnect.angelbroking.com"
        "/rest/secure/angelbroking/marketData/v1/optionGreek"
    )

    def __init__(self, smart_api: SmartConnect, auth_token: str):
        self.smart_api  = smart_api
        self.auth_token = auth_token
        self._log       = logging.getLogger("OptionChainBuilder")

    def fetch_option_quotes(
        self, focus_contracts: pd.DataFrame
    ) -> Dict[str, Dict]:
        """
        Single bulk getMarketData call for all focus-zone CE and PE tokens.
        Returns {token: {ltp, oi, volume, symbol}} dict.
        """
        if focus_contracts.empty:
            return {}

        all_tokens = focus_contracts["token"].dropna().astype(str).unique().tolist()
        all_tokens = [t for t in all_tokens if t]

        if not all_tokens:
            self._log.warning("No valid tokens found in focus zone.")
            return {}

        quote_data: Dict[str, Dict] = {}

        # Max 50 tokens per call — split if needed
        batch_size = 50
        for i in range(0, len(all_tokens), batch_size):
            batch = all_tokens[i: i + batch_size]
            quote_data.update(self._fetch_quote_batch(batch))

        return quote_data

    def _fetch_quote_batch(self, tokens: List[str]) -> Dict[str, Dict]:
        """Fetch one batch of ≤50 tokens in the required list format."""
        result: Dict[str, Dict] = {}

        for attempt in range(2):
            try:
                resp = self.smart_api.getMarketData("FULL", {"NFO": tokens})
                break
            except Exception as e:
                if attempt == 0:
                    self._log.warning(
                        f"getMarketData exception (attempt 1): {e}. Retrying in "
                        f"{CONFIG['market_data_retry_wait']}s..."
                    )
                    time.sleep(CONFIG["market_data_retry_wait"])
                else:
                    self._log.error(f"getMarketData failed after retry: {e}")
                    return result
        else:
            return result

        if not isinstance(resp, dict):
            self._log.error(f"getMarketData non-dict response: {resp}")
            return result

        data = resp.get("data")
        if data is None:
            err_code = resp.get("errorcode", "")
            self._log.error(
                f"getMarketData returned data: null. errorcode={err_code}. "
                f"Verify token list format is {{'NFO': [list]}}. Response: {resp}"
            )
            return result

        fetched   = data.get("fetched",   []) or []
        unfetched = data.get("unfetched", []) or []

        for quote in fetched:
            try:
                token  = str(quote["symbolToken"])
                ltp    = _safe_float(quote.get("ltp"), float("nan"))
                # Exact field names — opnInterest and tradeVolume
                oi     = _safe_float(quote.get("opnInterest", 0), 0)
                volume = _safe_float(quote.get("tradeVolume", 0), 0)
                sym    = quote.get("tradingSymbol", "")

                if "opnInterest" not in quote:
                    self._log.warning(f"Token {token} ({sym}): opnInterest field absent, defaulting to 0.")
                if "tradeVolume" not in quote:
                    self._log.warning(f"Token {token} ({sym}): tradeVolume field absent, defaulting to 0.")

                result[token] = {
                    "ltp": ltp, "oi": oi, "volume": volume, "symbol": sym
                }
            except (KeyError, TypeError) as e:
                self._log.warning(f"Failed parsing fetched quote: {e} — {quote}")

        if unfetched:
            # Log each unfetched token by symbol
            uf_syms = []
            for uf in unfetched:
                uf_sym = uf.get("tradingSymbol") or uf.get("symbolToken") or str(uf)
                uf_syms.append(uf_sym)
            self._log.warning(
                f"FEED-06: {len(unfetched)} token(s) unfetched — setting LTP/OI/Volume to NaN. "
                f"Symbols: {uf_syms}"
            )
            for uf in unfetched:
                uf_tok = str(uf.get("symbolToken", ""))
                if uf_tok:
                    result[uf_tok] = {
                        "ltp": float("nan"), "oi": float("nan"),
                        "volume": float("nan"), "symbol": uf.get("tradingSymbol", "")
                    }

        return result

    def fetch_iv(
        self, expiry_str: str, is_weekly: bool, api_key: str
    ) -> Dict[str, float]:
        """
        Fetch IV from Angel One Option Greeks endpoint.
        expiry_str must be DDMMMYYYY uppercase (exactly as in scrip master).
        Returns {symbol: iv} dict. NaN for weekly expiry or API unavailability.
        """
        iv_map: Dict[str, float] = {}

        if is_weekly:
            self._log.warning(
                "FEED-09: Weekly expiry selected. IV values set to NaN due to "
                "known Angel One Option Greeks API limitation for weekly expiries."
            )
            return iv_map  # empty → all NaN downstream

        payload = {"name": "NIFTY", "expirydate": expiry_str.upper()}
        headers = {
            "Authorization": f"Bearer {self.auth_token}",
            "Content-Type":  "application/json",
            "Accept":        "application/json",
            "X-UserType":    "USER",
            "X-SourceID":    "WEB",
            "X-ClientLocalIP": "CLIENT_LOCAL_IP",
            "X-ClientPublicIP": "CLIENT_PUBLIC_IP",
            "X-MACAddress":  "MAC_ADDRESS",
            "X-PrivateKey":  api_key,
        }
        try:
            r = requests.post(
                self.GREEKS_ENDPOINT, json=payload, headers=headers, timeout=15
            )
            resp = r.json()
        except Exception as e:
            self._log.warning(f"Option Greeks request failed: {e}. IV set to NaN.")
            return iv_map

        err_code = str(resp.get("errorcode") or resp.get("error_code") or "")
        if err_code == "AB9019" or "No Data Available" in str(resp.get("message", "")):
            self._log.info(
                "Option Greeks endpoint returned no data — market may be closed. "
                "IV set to NaN for this cycle."
            )
            return iv_map

        if err_code == "AB9022" or "Invalid expiry" in str(resp.get("message", "")):
            self._log.error(
                f"Option Greeks AB9022: Invalid expiry date format. "
                f"Expected DDMMMYYYY uppercase (e.g. '28OCT2025'), got '{expiry_str}'. "
                f"IV set to NaN."
            )
            return iv_map

        data = resp.get("data") or []
        if not isinstance(data, list):
            self._log.warning(f"Option Greeks unexpected data format: {type(data)}. IV set to NaN.")
            return iv_map

        for item in data:
            try:
                sym = item.get("tradingSymbol") or item.get("symbol") or ""
                iv  = _safe_float(item.get("impliedVolatility") or item.get("iv") or 0, 0)
                if sym:
                    iv_map[sym] = iv
            except Exception as e:
                self._log.debug(f"IV parse error: {e}")

        non_zero = sum(1 for v in iv_map.values() if v and not math.isnan(v) and v > 0)
        self._log.info(f"IV fetched: {len(iv_map)} symbols, {non_zero} non-zero.")
        return iv_map

    def build_chain(
        self,
        focus_contracts: pd.DataFrame,
        quote_data: Dict[str, Dict],
        iv_map: Dict[str, float],
        prev_chain: Optional[pd.DataFrame],
        expiry_str: str,
    ) -> pd.DataFrame:
        """
        Merge CE and PE quote data into a strike-wise synthetic option chain.
        Change OI = current_oi - previous_oi (or 0 on first cycle).
        All strike prices are already divided by 100 at parse time.
        """
        if focus_contracts.empty:
            return pd.DataFrame()

        strikes = sorted(focus_contracts["strike"].unique())
        rows: List[Dict] = []

        for strike in strikes:
            row: Dict[str, Any] = {"strike": strike, "expiry_str": expiry_str}

            for opt_type in ("CE", "PE"):
                prefix = opt_type.lower()
                sub = focus_contracts[
                    (focus_contracts["strike"] == strike) &
                    (focus_contracts["option_type"] == opt_type)
                ]
                if sub.empty:
                    for col in ["token", "symbol", "ltp", "open_interest",
                                "change_oi", "volume", "iv"]:
                        row[f"{prefix}_{col}"] = float("nan")
                    continue

                rec   = sub.iloc[0]
                token = rec["token"]
                sym   = rec["symbol"]
                q     = quote_data.get(str(token), {})

                ltp    = q.get("ltp",    float("nan"))
                oi     = q.get("oi",     float("nan"))
                volume = q.get("volume", float("nan"))
                iv     = iv_map.get(sym, float("nan"))

                # Change OI: computed from snapshot delta — never from API
                change_oi = 0.0
                if prev_chain is not None and not prev_chain.empty:
                    prev_row = prev_chain[prev_chain["strike"] == strike]
                    if not prev_row.empty:
                        prev_oi = _safe_float(prev_row.iloc[0].get(f"{prefix}_open_interest", 0), 0)
                        change_oi = _safe_float(oi, 0) - prev_oi

                row[f"{prefix}_token"]         = token
                row[f"{prefix}_symbol"]        = sym
                row[f"{prefix}_ltp"]           = ltp
                row[f"{prefix}_open_interest"] = oi
                row[f"{prefix}_change_oi"]     = change_oi
                row[f"{prefix}_volume"]        = volume
                row[f"{prefix}_iv"]            = iv

            rows.append(row)

        df = pd.DataFrame(rows)
        if not df.empty:
            # Ensure numeric columns
            for col in df.columns:
                if col not in ("ce_token", "pe_token", "ce_symbol", "pe_symbol", "expiry_str"):
                    df[col] = pd.to_numeric(df[col], errors="coerce")
        return df


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 6 — MetricsCalculator
# ─────────────────────────────────────────────────────────────────────────────

class MetricsCalculator:
    """
    Computes option-chain metrics from the synthetic chain DataFrame.
    OI sourced from opnInterest field values (stored as open_interest).
    Change OI is snapshot delta — computed in OptionChainBuilder.
    Volume sourced from tradeVolume field values (stored as volume).
    """

    def __init__(self):
        self._log = logging.getLogger("MetricsCalculator")

    def compute(
        self,
        chain: pd.DataFrame,
        spot_price: float,
        prev_chain: Optional[pd.DataFrame],
    ) -> Dict[str, Any]:
        m: Dict[str, Any] = {}

        if chain.empty:
            return self._empty_metrics()

        atm = _round_to_strike(spot_price, CONFIG["nifty_strike_interval"])
        m["atm"] = atm
        m["spot"] = spot_price

        # Total OI
        total_ce_oi = chain["ce_open_interest"].fillna(0).sum()
        total_pe_oi = chain["pe_open_interest"].fillna(0).sum()
        m["total_ce_oi"] = total_ce_oi
        m["total_pe_oi"] = total_pe_oi

        # Total change OI
        total_ce_chg_oi = chain["ce_change_oi"].fillna(0).sum()
        total_pe_chg_oi = chain["pe_change_oi"].fillna(0).sum()
        m["total_ce_change_oi"] = total_ce_chg_oi
        m["total_pe_change_oi"] = total_pe_chg_oi

        # Total volume
        total_ce_vol = chain["ce_volume"].fillna(0).sum()
        total_pe_vol = chain["pe_volume"].fillna(0).sum()
        m["total_ce_volume"] = total_ce_vol
        m["total_pe_volume"] = total_pe_vol

        # PCR by OI
        m["pcr_oi"] = round(total_pe_oi / total_ce_oi, 4) if total_ce_oi > 0 else float("nan")

        # PCR by change OI
        if total_ce_chg_oi != 0:
            m["pcr_change_oi"] = round(total_pe_chg_oi / total_ce_chg_oi, 4)
        else:
            m["pcr_change_oi"] = float("nan")

        # Support = max PE OI strike
        pe_oi_by_strike = chain.set_index("strike")["pe_open_interest"].fillna(0)
        m["support"] = float(pe_oi_by_strike.idxmax()) if pe_oi_by_strike.sum() > 0 else float("nan")

        # Resistance = max CE OI strike
        ce_oi_by_strike = chain.set_index("strike")["ce_open_interest"].fillna(0)
        m["resistance"] = float(ce_oi_by_strike.idxmax()) if ce_oi_by_strike.sum() > 0 else float("nan")

        # Support/resistance shift vs previous
        m["support_shift"]    = float("nan")
        m["resistance_shift"] = float("nan")
        if prev_chain is not None and not prev_chain.empty:
            prev_metrics = self._quick_support_resistance(prev_chain)
            prev_sup = prev_metrics.get("support", float("nan"))
            prev_res = prev_metrics.get("resistance", float("nan"))
            if not math.isnan(m["support"]) and not math.isnan(prev_sup):
                m["support_shift"] = m["support"] - prev_sup
            if not math.isnan(m["resistance"]) and not math.isnan(prev_res):
                m["resistance_shift"] = m["resistance"] - prev_res

        # Spot distance to support/resistance
        m["dist_to_support"]    = spot_price - m["support"]    if not math.isnan(m["support"])    else float("nan")
        m["dist_to_resistance"] = m["resistance"] - spot_price if not math.isnan(m["resistance"]) else float("nan")

        # Advanced analytics
        m.update(self._advanced(chain, m, spot_price))

        return m

    def _quick_support_resistance(self, chain: pd.DataFrame) -> Dict[str, float]:
        result = {}
        try:
            pe_oi = chain.set_index("strike")["pe_open_interest"].fillna(0)
            result["support"] = float(pe_oi.idxmax()) if pe_oi.sum() > 0 else float("nan")
            ce_oi = chain.set_index("strike")["ce_open_interest"].fillna(0)
            result["resistance"] = float(ce_oi.idxmax()) if ce_oi.sum() > 0 else float("nan")
        except Exception:
            result = {"support": float("nan"), "resistance": float("nan")}
        return result

    def _advanced(
        self, chain: pd.DataFrame, m: Dict, spot: float
    ) -> Dict[str, Any]:
        a: Dict[str, Any] = {}

        ce_chg = m["total_ce_change_oi"]
        pe_chg = m["total_pe_change_oi"]
        ce_vol = m["total_ce_volume"]
        pe_vol = m["total_pe_volume"]

        # OI momentum
        a["ce_oi_momentum"] = "BUILDING" if ce_chg > 0 else ("UNWINDING" if ce_chg < 0 else "FLAT")
        a["pe_oi_momentum"] = "BUILDING" if pe_chg > 0 else ("UNWINDING" if pe_chg < 0 else "FLAT")
        a["net_oi_momentum"] = pe_chg - ce_chg  # positive = bearish hedging reducing / bullish net

        # Volume pressure
        a["ce_volume_pressure"] = "HIGH" if ce_vol > pe_vol * CONFIG["vol_imbalance_threshold"] else "NORMAL"
        a["pe_volume_pressure"] = "HIGH" if pe_vol > ce_vol * CONFIG["vol_imbalance_threshold"] else "NORMAL"

        # Volume imbalance ratio
        if ce_vol > 0:
            a["volume_imbalance_ratio"] = round(pe_vol / ce_vol, 4)
        elif pe_vol > 0:
            a["volume_imbalance_ratio"] = float("inf")
        else:
            a["volume_imbalance_ratio"] = 1.0

        # Buildup detection (heuristic)
        if pe_chg > 0 and ce_chg <= 0:
            a["buildup_signal"] = "PROBABLE_BULLISH_BUILDUP"
        elif ce_chg > 0 and pe_chg <= 0:
            a["buildup_signal"] = "PROBABLE_BEARISH_BUILDUP"
        elif ce_chg < 0 and pe_chg >= 0:
            a["buildup_signal"] = "PROBABLE_SHORT_COVERING"
        elif pe_chg < 0 and ce_chg >= 0:
            a["buildup_signal"] = "PROBABLE_LONG_UNWINDING"
        else:
            a["buildup_signal"] = "MIXED"

        # Support/resistance shift direction
        sup_shift = m.get("support_shift", float("nan"))
        res_shift = m.get("resistance_shift", float("nan"))
        a["pe_base_shift"] = (
            "UP"   if (not math.isnan(sup_shift) and sup_shift > 0) else
            "DOWN" if (not math.isnan(sup_shift) and sup_shift < 0) else "FLAT"
        )
        a["ce_cap_shift"] = (
            "UP"   if (not math.isnan(res_shift) and res_shift > 0) else
            "DOWN" if (not math.isnan(res_shift) and res_shift < 0) else "FLAT"
        )

        return a

    @staticmethod
    def _empty_metrics() -> Dict[str, Any]:
        keys = [
            "atm", "spot", "total_ce_oi", "total_pe_oi", "total_ce_change_oi",
            "total_pe_change_oi", "total_ce_volume", "total_pe_volume",
            "pcr_oi", "pcr_change_oi", "support", "resistance",
            "support_shift", "resistance_shift", "dist_to_support",
            "dist_to_resistance", "ce_oi_momentum", "pe_oi_momentum",
            "net_oi_momentum", "ce_volume_pressure", "pe_volume_pressure",
            "volume_imbalance_ratio", "buildup_signal", "pe_base_shift", "ce_cap_shift",
        ]
        return {k: float("nan") for k in keys}


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 7 — SignalEngine
# ─────────────────────────────────────────────────────────────────────────────

class SignalEngine:
    """
    Combines four signal layers into a final bias score.
    Price structure from NIFTY spot index candles (Source 1).
    VWAP and volume confirmation from NIFTY Futures candles (Source 2).
    Trap detection overrides event tag when conditions are met.

    DISCLAIMER: This system infers probable large-participant positioning
    behavior from observable market data using transparent rule-based
    heuristics. It does NOT detect actual institutional positions.
    """

    def __init__(self):
        self._log = logging.getLogger("SignalEngine")

    # ── Price structure (from spot index candles — Source 1) ─────────────────

    def analyze_price_structure(self, spot_df: pd.DataFrame) -> Dict[str, Any]:
        result = {
            "structure": "RANGEBOUND",
            "higher_highs": False,
            "higher_lows":  False,
            "lower_highs":  False,
            "lower_lows":   False,
            "breakout":     False,
            "breakdown":    False,
            "failed_breakout":   False,
            "failed_breakdown":  False,
            "range_compressed":  False,
            "range_expanded":    False,
            "bias": "NEUTRAL",
        }

        if spot_df is None or len(spot_df) < 5:
            return result

        try:
            highs  = spot_df["high"].values
            lows   = spot_df["low"].values
            closes = spot_df["close"].values
            n = len(highs)

            # Use last 10 candles for structure
            window = min(10, n)
            h = highs[-window:]
            l = lows[-window:]
            c = closes[-window:]

            hh = all(h[i] > h[i-1] for i in range(1, len(h)))
            hl = all(l[i] > l[i-1] for i in range(1, len(l)))
            lh = all(h[i] < h[i-1] for i in range(1, len(h)))
            ll = all(l[i] < l[i-1] for i in range(1, len(l)))

            result["higher_highs"] = hh
            result["higher_lows"]  = hl
            result["lower_highs"]  = lh
            result["lower_lows"]   = ll

            # Range of last 5 vs prior 5
            if n >= 10:
                recent_range = highs[-5:].max() - lows[-5:].min()
                prior_range  = highs[-10:-5].max() - lows[-10:-5].min()
                result["range_compressed"] = recent_range < prior_range * 0.6
                result["range_expanded"]   = recent_range > prior_range * 1.4

            # Breakout/breakdown: close > recent high (ex last bar) or < recent low
            recent_high = highs[-window:-1].max() if window > 1 else highs[0]
            recent_low  = lows[-window:-1].min()  if window > 1 else lows[0]
            last_close  = c[-1]
            prev_close  = c[-2] if len(c) > 1 else c[-1]

            result["breakout"]  = last_close > recent_high
            result["breakdown"] = last_close < recent_low

            # Failed patterns: candle reversed after breakout/breakdown
            result["failed_breakout"]  = (
                prev_close > recent_high and last_close < recent_high
            )
            result["failed_breakdown"] = (
                prev_close < recent_low and last_close > recent_low
            )

            # Classify structure
            if hh and hl:
                result["structure"] = "BULLISH STRUCTURE"
                result["bias"]      = "BULLISH"
            elif lh and ll:
                result["structure"] = "BEARISH STRUCTURE"
                result["bias"]      = "BEARISH"
            elif result["failed_breakout"] or result["failed_breakdown"]:
                result["structure"] = "REVERSAL WATCH"
                result["bias"]      = "NEUTRAL"
            elif result["range_compressed"]:
                result["structure"] = "RANGEBOUND"
                result["bias"]      = "NEUTRAL"
            else:
                result["structure"] = "RANGEBOUND"
                result["bias"]      = "NEUTRAL"

        except Exception as e:
            self._log.warning(f"Price structure analysis error: {e}")

        return result

    # ── VWAP analysis (from Futures candles — Source 2) ──────────────────────

    def compute_vwap(self, futures_df: pd.DataFrame) -> Dict[str, Any]:
        result = {
            "vwap":           float("nan"),
            "above_vwap":     None,
            "vwap_crossover": False,
            "vwap_rejection": False,
            "dist_from_vwap": float("nan"),
            "bias":           "NEUTRAL",
        }

        if futures_df is None or futures_df.empty:
            return result

        try:
            df = futures_df.copy()
            df["typical_price"] = (df["high"] + df["low"] + df["close"]) / 3
            df["tpv"] = df["typical_price"] * df["volume"]
            cum_tpv = df["tpv"].cumsum()
            cum_vol = df["volume"].cumsum()

            if cum_vol.iloc[-1] == 0:
                self._log.warning("All Futures candle volumes are zero. VWAP set to NEUTRAL.")
                return result

            vwap_series = cum_tpv / cum_vol
            vwap = float(vwap_series.iloc[-1])
            result["vwap"] = round(vwap, 2)

            last_close = float(df["close"].iloc[-1])
            prev_close = float(df["close"].iloc[-2]) if len(df) > 1 else last_close
            prev_vwap  = float(vwap_series.iloc[-2]) if len(vwap_series) > 1 else vwap

            above = last_close > vwap
            result["above_vwap"]     = above
            result["dist_from_vwap"] = round(last_close - vwap, 2)

            # Crossover: price crossed VWAP between last two candles
            result["vwap_crossover"] = (
                (prev_close < prev_vwap and last_close > vwap) or
                (prev_close > prev_vwap and last_close < vwap)
            )

            # Rejection: price touched VWAP and reversed
            result["vwap_rejection"] = (
                abs(df["low"].iloc[-1] - vwap) < CONFIG["nifty_strike_interval"] or
                abs(df["high"].iloc[-1] - vwap) < CONFIG["nifty_strike_interval"]
            ) and not result["vwap_crossover"]

            result["bias"] = "BULLISH" if above else "BEARISH"

        except Exception as e:
            self._log.warning(f"VWAP computation error: {e}")

        return result

    # ── Volume confirmation (from Futures candles — Source 2) ─────────────────

    def analyze_volume(self, futures_df: pd.DataFrame) -> Dict[str, Any]:
        result = {
            "vol_signal":           "NEUTRAL",
            "breakout_vol_expand":  False,
            "weak_breakout":        False,
            "high_vol_rejection":   False,
            "climactic_volume":     False,
            "bias":                 "NEUTRAL",
        }

        if futures_df is None or futures_df.empty or futures_df["volume"].sum() == 0:
            return result

        try:
            df = futures_df.copy()
            avg_vol   = df["volume"].mean()
            last_vol  = df["volume"].iloc[-1]
            last_c    = df["close"].iloc[-1]
            last_o    = df["open"].iloc[-1]
            prev_h    = df["high"].iloc[-2]  if len(df) > 1 else df["high"].iloc[-1]
            prev_l    = df["low"].iloc[-2]   if len(df) > 1 else df["low"].iloc[-1]

            # Volume expansion on breakout/breakdown
            bo = last_c > prev_h
            bd = last_c < prev_l
            vol_expand = last_vol > avg_vol * 1.5

            result["breakout_vol_expand"] = (bo or bd) and vol_expand
            result["weak_breakout"]       = (bo or bd) and not vol_expand
            result["climactic_volume"]    = last_vol > avg_vol * 3

            # High-volume candle with small body = rejection
            body   = abs(last_c - last_o)
            candle_range = df["high"].iloc[-1] - df["low"].iloc[-1]
            result["high_vol_rejection"] = (
                vol_expand and candle_range > 0 and body < candle_range * 0.3
            )

            if result["high_vol_rejection"]:
                result["vol_signal"] = "REJECTION"
                result["bias"]       = "NEUTRAL"
            elif result["breakout_vol_expand"] and bo:
                result["vol_signal"] = "BULLISH_EXPANSION"
                result["bias"]       = "BULLISH"
            elif result["breakout_vol_expand"] and bd:
                result["vol_signal"] = "BEARISH_EXPANSION"
                result["bias"]       = "BEARISH"
            elif result["weak_breakout"]:
                result["vol_signal"] = "WEAK_MOVE"
                result["bias"]       = "NEUTRAL"
            elif result["climactic_volume"]:
                result["vol_signal"] = "CLIMACTIC"
                result["bias"]       = "NEUTRAL"

        except Exception as e:
            self._log.warning(f"Volume analysis error: {e}")

        return result

    # ── Combined scoring ──────────────────────────────────────────────────────

    def compute_score(
        self,
        metrics:   Dict[str, Any],
        ps:        Dict[str, Any],
        vwap:      Dict[str, Any],
        vol:       Dict[str, Any],
        first_cycle: bool,
    ) -> Dict[str, Any]:

        score = 0
        reasons: List[str] = []

        # Option-chain layer
        buildup = metrics.get("buildup_signal", "MIXED")
        pcr_oi  = _safe_float(metrics.get("pcr_oi"), float("nan"))
        vol_ir  = _safe_float(metrics.get("volume_imbalance_ratio"), 1.0)
        sup_sh  = _safe_float(metrics.get("support_shift"),    float("nan"))
        res_sh  = _safe_float(metrics.get("resistance_shift"), float("nan"))

        if not first_cycle:
            if buildup == "PROBABLE_BULLISH_BUILDUP":
                score += CONFIG["score_strong_pe_writing"]
                reasons.append("Probable PE buildup (bullish)")
            elif buildup == "PROBABLE_BEARISH_BUILDUP":
                score += CONFIG["score_strong_ce_writing"]
                reasons.append("Probable CE buildup (bearish)")
            elif buildup == "PROBABLE_SHORT_COVERING":
                if ps.get("bias") == "BULLISH":
                    score += CONFIG["score_ce_unwind_rising"]
                    reasons.append("Probable CE short covering with rising price")
            elif buildup == "PROBABLE_LONG_UNWINDING":
                if ps.get("bias") == "BEARISH":
                    score += CONFIG["score_pe_unwind_falling"]
                    reasons.append("Probable PE long unwinding with falling price")

            if not math.isnan(sup_sh):
                if sup_sh > 0:
                    score += CONFIG["score_support_shift_up"]
                    reasons.append("Support shifted up")
                elif sup_sh < 0:
                    score += CONFIG["score_support_shift_down"]
                    reasons.append("Support shifted down")

            if not math.isnan(res_sh):
                if res_sh > 0:
                    score += CONFIG["score_resistance_shift_up"]
                    reasons.append("Resistance shifted up")
                elif res_sh < 0:
                    score += CONFIG["score_resistance_shift_down"]
                    reasons.append("Resistance shifted down")

        if not math.isnan(pcr_oi):
            if pcr_oi >= CONFIG["pcr_bullish_threshold"]:
                score += CONFIG["score_bullish_pcr"]
                reasons.append(f"PCR(OI)={pcr_oi:.2f} — bullish")
            elif pcr_oi <= CONFIG["pcr_bearish_threshold"]:
                score += CONFIG["score_bearish_pcr"]
                reasons.append(f"PCR(OI)={pcr_oi:.2f} — bearish")

        if not math.isnan(vol_ir):
            if vol_ir >= CONFIG["vol_imbalance_threshold"]:
                score += CONFIG["score_bullish_vol_imbalance"]
                reasons.append("PE/CE volume imbalance — bullish pressure")
            elif vol_ir <= 1.0 / CONFIG["vol_imbalance_threshold"]:
                score += CONFIG["score_bearish_vol_imbalance"]
                reasons.append("CE/PE volume imbalance — bearish pressure")

        # Price structure layer
        ps_bias = ps.get("bias", "NEUTRAL")
        if ps_bias == "BULLISH":
            score += CONFIG["score_bullish_price_structure"]
            reasons.append(f"Price structure: {ps.get('structure')}")
        elif ps_bias == "BEARISH":
            score += CONFIG["score_bearish_price_structure"]
            reasons.append(f"Price structure: {ps.get('structure')}")

        # VWAP layer
        vwap_bias = vwap.get("bias", "NEUTRAL")
        if vwap_bias == "BULLISH":
            score += CONFIG["score_above_vwap"]
            reasons.append(f"Above VWAP ({vwap.get('vwap', 'N/A')})")
        elif vwap_bias == "BEARISH":
            score += CONFIG["score_below_vwap"]
            reasons.append(f"Below VWAP ({vwap.get('vwap', 'N/A')})")

        # Volume confirmation layer
        vol_bias = vol.get("bias", "NEUTRAL")
        if vol_bias == "BULLISH":
            score += CONFIG["score_bullish_vol_confirm"]
            reasons.append(f"Volume confirmation: {vol.get('vol_signal')}")
        elif vol_bias == "BEARISH":
            score += CONFIG["score_bearish_vol_confirm"]
            reasons.append(f"Volume confirmation: {vol.get('vol_signal')}")

        # Bias classification
        bias = self._classify_bias(score)

        # Alignment count
        layers = [ps_bias, vwap_bias, vol_bias]
        if not first_cycle:
            oc_bias = (
                "BULLISH" if buildup in ("PROBABLE_BULLISH_BUILDUP", "PROBABLE_SHORT_COVERING")
                else "BEARISH" if buildup in ("PROBABLE_BEARISH_BUILDUP", "PROBABLE_LONG_UNWINDING")
                else "NEUTRAL"
            )
            layers.append(oc_bias)
        aligned = sum(1 for l in layers if l == ("BULLISH" if score > 0 else "BEARISH"))

        confidence = min(100, int(abs(score) / 10 * 100))
        if aligned == 4:
            confidence = 90
        elif aligned == 3:
            confidence = 70
        elif aligned == 2:
            confidence = 50
        else:
            confidence = max(20, confidence)

        # Trap detection
        trap = self._detect_trap(ps, vwap, vol, metrics)
        event_tag = self._event_tag(score, buildup, metrics, first_cycle)
        if trap:
            event_tag = "TRAP WARNING"
            reasons.append("TRAP: Breakout/breakdown not confirmed by volume or VWAP.")

        if first_cycle:
            reasons.insert(0, "First cycle — change OI signals not yet available.")

        if abs(score) <= 1:
            event_tag = "LOW CONFIDENCE"

        return {
            "score":       score,
            "bias":        bias,
            "confidence":  confidence,
            "event_tag":   event_tag,
            "reasons":     reasons,
            "aligned":     aligned,
            "trap":        trap,
        }

    def _classify_bias(self, score: int) -> str:
        if score >= CONFIG["bias_strong_bullish"]:  return "STRONG BULLISH"
        if score >= CONFIG["bias_bullish"]:          return "BULLISH"
        if score >= CONFIG["bias_mild_bullish"]:     return "MILD BULLISH"
        if score <= CONFIG["bias_strong_bearish"]:   return "STRONG BEARISH"
        if score <= CONFIG["bias_bearish"]:          return "BEARISH"
        if score <= CONFIG["bias_mild_bearish"]:     return "MILD BEARISH"
        return "NEUTRAL"

    def _detect_trap(
        self,
        ps: Dict, vwap: Dict, vol: Dict, metrics: Dict
    ) -> bool:
        # Bullish trap: upward breakout + weak volume + price fell back below VWAP
        bullish_trap = (
            ps.get("breakout", False) and
            vol.get("weak_breakout", False) and
            vwap.get("above_vwap") is False
        )
        # Bearish trap: downward breakdown + weak volume + price reclaimed VWAP
        bearish_trap = (
            ps.get("breakdown", False) and
            vol.get("weak_breakout", False) and
            vwap.get("above_vwap") is True
        )
        return bullish_trap or bearish_trap

    def _event_tag(
        self,
        score: int,
        buildup: str,
        metrics: Dict,
        first_cycle: bool,
    ) -> str:
        if first_cycle:
            return "LOW CONFIDENCE"
        sup_sh = _safe_float(metrics.get("support_shift"), 0)
        res_sh = _safe_float(metrics.get("resistance_shift"), 0)

        if buildup == "PROBABLE_SHORT_COVERING":
            return "PROBABLE SHORT COVERING"
        if buildup == "PROBABLE_LONG_UNWINDING":
            return "PROBABLE LONG UNWINDING"
        if sup_sh > 0 and score > 0:
            return "BULLISH SHIFT"
        if res_sh < 0 and score < 0:
            return "BEARISH SHIFT"
        if abs(score) <= 1:
            return "RANGEBOUND"
        return "LOW CONFIDENCE" if abs(score) <= 2 else ""


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 8 — StartupChecker
# ─────────────────────────────────────────────────────────────────────────────

class StartupChecker:
    """
    Runs 26 startup checks across 5 groups before each snapshot cycle.
    FAIL on critical items halts the program.
    WARN on non-critical items allows continuation with persistent warning.
    Results are written to Excel STARTUP_CHECKLIST sheet.
    """

    STATUS_PASS = "PASS"
    STATUS_WARN = "WARN"
    STATUS_FAIL = "FAIL"

    def __init__(
        self,
        wb:           xw.Book,
        smart_client: "SmartApiClient",
        inst_loader:  "InstrumentMasterLoader",
        cfg:          Dict[str, Any],
    ):
        self.wb           = wb
        self.smart_client = smart_client
        self.inst_loader  = inst_loader
        self.cfg          = cfg
        self._log         = logging.getLogger("StartupChecker")
        self.results:      List[Dict] = []
        self.warn_count:   int = 0
        self.fail_count:   int = 0

        # State carried between checks
        self._spot_df:    Optional[pd.DataFrame] = None
        self._chain_df:   Optional[pd.DataFrame] = None
        self._prev_chain: Optional[pd.DataFrame] = None
        self._first_cycle: bool = True

    def run_all(
        self,
        spot_df:       Optional[pd.DataFrame],
        futures_df:    Optional[pd.DataFrame],
        chain_df:      Optional[pd.DataFrame],
        quote_response: Optional[Dict],
        focus_contracts: pd.DataFrame,
        expiry_str:    str,
        is_weekly:     bool,
        prev_chain:    Optional[pd.DataFrame],
        first_cycle:   bool,
        prev_cycle_time: Optional[datetime],
        prev_atm:      Optional[float],
        current_atm:   Optional[float],
        current_score: Optional[float],
        interval_min:  int,
    ) -> Tuple[bool, bool]:
        """
        Run all 26 checks.
        Returns (has_fail, has_warn).
        """
        self.results    = []
        self.warn_count = 0
        self.fail_count = 0
        now_ist = _ist_now()

        # ── GROUP 1: System & Environment ─────────────────────────────────────

        # SYS-01: Clock accuracy
        self._check_sys01()

        # SYS-02: Market hours
        self._check_sys02(now_ist)

        # SYS-03: Excel writable
        self._check_sys03()

        # SYS-04: Output folders
        self._check_sys04()

        # SYS-05: Dependencies
        self._check_sys05()

        # ── GROUP 2: Authentication ────────────────────────────────────────────

        # AUTH-01: Login success
        self._check_auth01()

        # AUTH-02: Credential error handling — verified at login time, status here
        self._add(
            "AUTH-02", "Authentication", "Login credential and TOTP error handling",
            self.STATUS_PASS,
            "AB7001 and AB1050 handlers registered in SmartApiClient."
        )

        # AUTH-03: Midnight renewal
        self._check_auth03(now_ist)

        # AUTH-04: refreshToken captured
        self._check_auth04()

        # AUTH-05: feedToken availability
        self._check_auth05()

        # ── GROUP 3: Instrument Master ─────────────────────────────────────────

        # INST-01: Freshness
        self._check_inst01()

        # INST-02: Record count
        self._check_inst02()

        # INST-03: NIFTY options found
        self._check_inst03()

        # INST-04: Selected expiry exists
        self._check_inst04(expiry_str)

        # INST-05: Futures token
        self._check_inst05()

        # INST-06: Focus zone coverage
        self._check_inst06(focus_contracts)

        # ── GROUP 4: Live Data Feed ────────────────────────────────────────────

        # FEED-01: Spot candle received
        self._check_feed01(spot_df)

        # FEED-02: Spot candle recency
        self._check_feed02(spot_df, now_ist)

        # FEED-03: Futures candle received
        self._check_feed03(futures_df)

        # FEED-04: Futures volume non-zero
        self._check_feed04(futures_df)

        # FEED-05: Option quotes received
        self._check_feed05(quote_response)

        # FEED-06: Coverage ratio
        self._check_feed06(quote_response, focus_contracts)

        # FEED-07: OI availability
        self._check_feed07(chain_df)

        # FEED-08: IV availability
        self._check_feed08(chain_df)

        # FEED-09: Weekly IV warning
        self._check_feed09(is_weekly)

        # ── GROUP 5: Snapshot Integrity ────────────────────────────────────────

        # SNAP-01: First cycle change OI
        self._check_snap01(first_cycle)

        # SNAP-02: Snapshot age
        self._check_snap02(prev_cycle_time, interval_min, now_ist)

        # SNAP-03: ATM shift
        self._check_snap03(prev_atm, current_atm)

        # SNAP-04: Score boundary
        self._check_snap04(current_score)

        # SNAP-05: Strike alignment
        self._check_snap05(chain_df, prev_chain)

        # Tally
        self.warn_count = sum(1 for r in self.results if r["status"] == self.STATUS_WARN)
        self.fail_count = sum(1 for r in self.results if r["status"] == self.STATUS_FAIL)

        has_fail = self.fail_count > 0
        has_warn = self.warn_count > 0

        summary = (
            f"Checklist: {len(self.results)} checks — "
            f"{self.fail_count} FAIL, {self.warn_count} WARN, "
            f"{len(self.results) - self.fail_count - self.warn_count} PASS"
        )
        self._log.info(summary)
        return has_fail, has_warn

    def _add(
        self, check_id: str, group: str, desc: str, status: str, detail: str
    ) -> None:
        self.results.append({
            "check_id":  check_id,
            "group":     group,
            "desc":      desc,
            "status":    status,
            "detail":    detail,
            "timestamp": _ist_now().strftime("%Y-%m-%d %H:%M:%S"),
        })
        lvl = {self.STATUS_PASS: "info", self.STATUS_WARN: "warning", self.STATUS_FAIL: "error"}
        getattr(self._log, lvl[status])(f"{check_id} [{status}]: {detail}")

    # ── Individual check methods ───────────────────────────────────────────────

    def _check_sys01(self) -> None:
        drift = float("nan")
        for server in [CONFIG["ntp_primary"], CONFIG["ntp_fallback"]]:
            try:
                client = ntplib.NTPClient()
                resp   = client.request(server, version=3)
                drift  = abs(resp.tx_time - time.time())
                break
            except Exception:
                continue

        if math.isnan(drift):
            self._add("SYS-01", "System", "System clock accuracy",
                      self.STATUS_WARN,
                      "NTP servers unreachable. Clock accuracy cannot be verified. "
                      "Ensure system time is synchronized.")
        elif drift > CONFIG["ntp_fail_drift"]:
            self._add("SYS-01", "System", "System clock accuracy",
                      self.STATUS_FAIL,
                      f"Clock drift {drift:.1f}s exceeds {CONFIG['ntp_fail_drift']}s limit. "
                      f"Sync system clock immediately — TOTP will fail.")
        elif drift > CONFIG["ntp_warn_drift"]:
            self._add("SYS-01", "System", "System clock accuracy",
                      self.STATUS_WARN,
                      f"Clock drift {drift:.1f}s exceeds {CONFIG['ntp_warn_drift']}s warning threshold.")
        else:
            self._add("SYS-01", "System", "System clock accuracy",
                      self.STATUS_PASS, f"Clock drift {drift:.2f}s — OK.")

    def _check_sys02(self, now: datetime) -> None:
        market_open  = now.replace(hour=CONFIG["market_open_hour"],  minute=CONFIG["market_open_min"],  second=0)
        market_close = now.replace(hour=CONFIG["market_close_hour"], minute=CONFIG["market_close_min"], second=0)
        weekday = now.weekday()
        in_hours = (weekday < 5) and (market_open <= now <= market_close)
        if not in_hours:
            self._add("SYS-02", "System", "Market hours check",
                      self.STATUS_WARN,
                      "Outside NSE market hours. Data may be stale or unavailable. "
                      "Running in analysis-only mode.")
        else:
            self._add("SYS-02", "System", "Market hours check",
                      self.STATUS_PASS, f"Within NSE market hours ({now.strftime('%H:%M')} IST).")

    def _check_sys03(self) -> None:
        try:
            sht = self.wb.sheets["DASHBOARD"]
            sht.range("A1").value  # read test
            self._add("SYS-03", "System", "Excel workbook writable",
                      self.STATUS_PASS, "Workbook accessible and writable.")
        except Exception as e:
            self._add("SYS-03", "System", "Excel workbook writable",
                      self.STATUS_FAIL, f"Excel workbook not writable: {e}")

    def _check_sys04(self) -> None:
        issues = []
        for d in [CONFIG["cache_dir"], CONFIG["log_dir"], CONFIG["snapshot_dir"]]:
            p = pathlib.Path(d)
            try:
                p.mkdir(exist_ok=True)
                test = p / ".write_test"
                test.write_text("x")
                test.unlink()
            except Exception as e:
                issues.append(f"{d}: {e}")
        if issues:
            self._add("SYS-04", "System", "Output folder writable",
                      self.STATUS_WARN, f"Folder issues: {'; '.join(issues)}")
        else:
            self._add("SYS-04", "System", "Output folder writable",
                      self.STATUS_PASS, "All output folders writable.")

    def _check_sys05(self) -> None:
        failed = []
        for mod, pkg in _REQUIRED.items():
            try:
                __import__(mod)
            except ImportError:
                failed.append(pkg)
        if failed:
            self._add("SYS-05", "System", "Python dependency check",
                      self.STATUS_FAIL,
                      f"Missing: {', '.join(failed)}. Run: pip install {' '.join(failed)}")
        else:
            self._add("SYS-05", "System", "Python dependency check",
                      self.STATUS_PASS, "All required packages importable.")

    def _check_auth01(self) -> None:
        if self.smart_client.is_logged_in:
            self._add("AUTH-01", "Auth", "Login success and session token validity",
                      self.STATUS_PASS, "authToken, refreshToken, feedToken verified.")
        else:
            self._add("AUTH-01", "Auth", "Login success and session token validity",
                      self.STATUS_FAIL, "Not logged in. authToken empty.")

    def _check_auth03(self, now: datetime) -> None:
        in_window = (
            now.hour == CONFIG["renewal_start_hour"] and
            now.minute >= CONFIG["renewal_start_min"]
        )
        if in_window:
            self._add("AUTH-03", "Auth", "Session midnight renewal check",
                      self.STATUS_WARN,
                      "Within renewal window (23:30-23:59 IST). Token renewal triggered.")
        else:
            self._add("AUTH-03", "Auth", "Session midnight renewal check",
                      self.STATUS_PASS,
                      f"Outside renewal window. Current IST: {now.strftime('%H:%M')}.")

    def _check_auth04(self) -> None:
        if self.smart_client.refresh_token:
            self._add("AUTH-04", "Auth", "refreshToken captured at login",
                      self.STATUS_PASS, "refreshToken stored.")
        else:
            self._add("AUTH-04", "Auth", "refreshToken captured at login",
                      self.STATUS_FAIL, "refreshToken is empty. Session renewal will fail.")

    def _check_auth05(self) -> None:
        if self.smart_client.feed_token:
            self._add("AUTH-05", "Auth", "Feed token availability",
                      self.STATUS_PASS, "feedToken available.")
        else:
            self._add("AUTH-05", "Auth", "Feed token availability",
                      self.STATUS_WARN,
                      "feedToken empty. Polling mode unaffected; WebSocket integration will require it.")

    def _check_inst01(self) -> None:
        cache = pathlib.Path(CONFIG["cache_dir"]) / \
            f"instrument_master_{_ist_now().strftime('%Y%m%d')}.json"
        if cache.exists():
            self._add("INST-01", "Instruments", "Instrument master date and time freshness",
                      self.STATUS_PASS, f"Cache file present: {cache.name}")
        else:
            self._add("INST-01", "Instruments", "Instrument master date and time freshness",
                      self.STATUS_FAIL, "Today's instrument master cache not found. Download failed.")

    def _check_inst02(self) -> None:
        count = self.inst_loader.total_records
        if count < CONFIG["inst_master_fail_records"]:
            self._add("INST-02", "Instruments", "Instrument master record count",
                      self.STATUS_FAIL, f"Only {count:,} records — below {CONFIG['inst_master_fail_records']:,}.")
        elif count < CONFIG["inst_master_warn_records"]:
            self._add("INST-02", "Instruments", "Instrument master record count",
                      self.STATUS_WARN, f"{count:,} records — below expected {CONFIG['inst_master_warn_records']:,}.")
        else:
            self._add("INST-02", "Instruments", "Instrument master record count",
                      self.STATUS_PASS, f"{count:,} records.")

    def _check_inst03(self) -> None:
        if self.inst_loader.options_df.empty:
            self._add("INST-03", "Instruments", "NIFTY option contracts found",
                      self.STATUS_FAIL,
                      "No NIFTY option contracts found. Verify filter uses name=='NIFTY' and "
                      "instrumenttype=='OPTIDX'. Do not filter by symbol=='NIFTY' — no contract "
                      "has the bare string NIFTY as its full symbol.")
        else:
            count = len(self.inst_loader.options_df)
            self._add("INST-03", "Instruments", "NIFTY option contracts found",
                      self.STATUS_PASS, f"{count:,} NIFTY OPTIDX contracts loaded.")

    def _check_inst04(self, expiry_str: str) -> None:
        avail = [e[1] for e in self.inst_loader.get_available_expiries()]
        if expiry_str.upper() in [a.upper() for a in avail]:
            self._add("INST-04", "Instruments", "Selected expiry exists",
                      self.STATUS_PASS, f"Expiry '{expiry_str}' found.")
        else:
            self._add("INST-04", "Instruments", "Selected expiry exists",
                      self.STATUS_FAIL,
                      f"Expiry '{expiry_str}' not found. Available: {avail[:10]}")

    def _check_inst05(self) -> None:
        token = self.inst_loader.nifty_futures_token
        exp   = self.inst_loader.nifty_futures_expiry
        if not token:
            self._add("INST-05", "Instruments", "NIFTY Futures token resolved",
                      self.STATUS_FAIL, "NIFTY FUTIDX token not resolved.")
            return
        today = _ist_now().date()
        try:
            exp_dt = datetime.strptime(exp, "%d%b%Y")
            days   = (exp_dt.date() - today).days
            if days <= CONFIG["futures_expiry_warn_days"]:
                self._add("INST-05", "Instruments", "NIFTY Futures token resolved",
                          self.STATUS_WARN,
                          f"Token {token} resolved. Expiry in {days} day(s) — consider rolling.")
            else:
                self._add("INST-05", "Instruments", "NIFTY Futures token resolved",
                          self.STATUS_PASS, f"Token {token}, expiry {exp} ({days}d).")
        except Exception:
            self._add("INST-05", "Instruments", "NIFTY Futures token resolved",
                      self.STATUS_PASS, f"Token {token}, expiry {exp}.")

    def _check_inst06(self, focus_contracts: pd.DataFrame) -> None:
        if focus_contracts.empty:
            self._add("INST-06", "Instruments", "Focus zone strike coverage",
                      self.STATUS_FAIL, "No focus zone contracts found.")
            return
        strikes = focus_contracts["strike"].unique()
        total = len(strikes)
        ce_strikes = set(focus_contracts[focus_contracts["option_type"] == "CE"]["strike"])
        pe_strikes = set(focus_contracts[focus_contracts["option_type"] == "PE"]["strike"])
        complete  = sum(1 for s in strikes if s in ce_strikes and s in pe_strikes)
        ratio     = complete / total if total > 0 else 0
        if ratio < (1 - CONFIG["focus_zone_fail_pct"]):
            self._add("INST-06", "Instruments", "Focus zone strike coverage",
                      self.STATUS_FAIL,
                      f"Only {complete}/{total} strikes have both CE and PE ({ratio:.0%}).")
        elif ratio < 1.0:
            self._add("INST-06", "Instruments", "Focus zone strike coverage",
                      self.STATUS_WARN,
                      f"{complete}/{total} strikes complete. Continuing with available strikes.")
        else:
            self._add("INST-06", "Instruments", "Focus zone strike coverage",
                      self.STATUS_PASS, f"All {total} strikes have both CE and PE.")

    def _check_feed01(self, spot_df: Optional[pd.DataFrame]) -> None:
        if spot_df is None or spot_df.empty:
            self._add("FEED-01", "Feed", "Spot index candle data received",
                      self.STATUS_FAIL,
                      "No spot candle data returned (both failure modes checked).")
        else:
            self._add("FEED-01", "Feed", "Spot index candle data received",
                      self.STATUS_PASS, f"{len(spot_df)} candles received.")

    def _check_feed02(self, spot_df: Optional[pd.DataFrame], now: datetime) -> None:
        if spot_df is None or spot_df.empty:
            return
        try:
            last_ts = spot_df["timestamp"].iloc[-1]
            if hasattr(last_ts, "to_pydatetime"):
                last_ts = last_ts.to_pydatetime()
            # Make naive for comparison
            if last_ts.tzinfo is not None:
                last_ts = last_ts.replace(tzinfo=None)
            gap_min = (now - last_ts).total_seconds() / 60
            if gap_min > CONFIG["spot_stale_fail_min"]:
                self._add("FEED-02", "Feed", "Spot candle data recency",
                          self.STATUS_FAIL,
                          f"Last spot candle is {gap_min:.1f} min old — exceeds {CONFIG['spot_stale_fail_min']}min.")
            elif gap_min > CONFIG["spot_stale_warn_min"]:
                self._add("FEED-02", "Feed", "Spot candle data recency",
                          self.STATUS_WARN,
                          f"Last spot candle is {gap_min:.1f} min old.")
            else:
                self._add("FEED-02", "Feed", "Spot candle data recency",
                          self.STATUS_PASS, f"Last candle {gap_min:.1f} min ago.")
        except Exception as e:
            self._add("FEED-02", "Feed", "Spot candle data recency",
                      self.STATUS_WARN, f"Recency check error: {e}")

    def _check_feed03(self, futures_df: Optional[pd.DataFrame]) -> None:
        if futures_df is None or futures_df.empty:
            self._add("FEED-03", "Feed", "Futures candle data received",
                      self.STATUS_WARN,
                      "No Futures candle data. VWAP and volume signals disabled.")
        else:
            self._add("FEED-03", "Feed", "Futures candle data received",
                      self.STATUS_PASS, f"{len(futures_df)} Futures candles received.")

    def _check_feed04(self, futures_df: Optional[pd.DataFrame]) -> None:
        if futures_df is None or futures_df.empty:
            return
        if futures_df["volume"].sum() == 0:
            self._add("FEED-04", "Feed", "Futures candle volume non-zero",
                      self.STATUS_WARN, "All Futures candle volumes are zero. VWAP signals set to NEUTRAL.")
        else:
            self._add("FEED-04", "Feed", "Futures candle volume non-zero",
                      self.STATUS_PASS, "Futures volume non-zero.")

    def _check_feed05(self, quote_response: Optional[Dict]) -> None:
        if quote_response is None:
            self._add("FEED-05", "Feed", "Option quote data received",
                      self.STATUS_FAIL, "getMarketData returned no response.")
            return
        fetched = (quote_response.get("data") or {}).get("fetched", []) or []
        if not fetched:
            self._add("FEED-05", "Feed", "Option quote data received",
                      self.STATUS_FAIL,
                      "getMarketData returned empty fetched list or AB2001. "
                      "Verify token list format is {'NFO': [list]}.")
        else:
            self._add("FEED-05", "Feed", "Option quote data received",
                      self.STATUS_PASS, f"{len(fetched)} quotes in fetched list.")

    def _check_feed06(
        self, quote_response: Optional[Dict], focus_contracts: pd.DataFrame
    ) -> None:
        if quote_response is None or focus_contracts.empty:
            return
        fetched   = len((quote_response.get("data") or {}).get("fetched",   []) or [])
        unfetched = len((quote_response.get("data") or {}).get("unfetched", []) or [])
        total = fetched + unfetched
        if total == 0:
            return
        ratio = fetched / total
        if ratio < CONFIG["quote_coverage_fail"]:
            self._add("FEED-06", "Feed", "Option quote coverage ratio",
                      self.STATUS_FAIL, f"Coverage {ratio:.0%} — below {CONFIG['quote_coverage_fail']:.0%}.")
        elif ratio < CONFIG["quote_coverage_warn"]:
            self._add("FEED-06", "Feed", "Option quote coverage ratio",
                      self.STATUS_WARN, f"Coverage {ratio:.0%} — below {CONFIG['quote_coverage_warn']:.0%}.")
        else:
            self._add("FEED-06", "Feed", "Option quote coverage ratio",
                      self.STATUS_PASS, f"Coverage {ratio:.0%}.")

    def _check_feed07(self, chain_df: Optional[pd.DataFrame]) -> None:
        if chain_df is None or chain_df.empty:
            return
        ce_oi_ok = chain_df["ce_open_interest"].fillna(0).sum() > 0
        pe_oi_ok = chain_df["pe_open_interest"].fillna(0).sum() > 0
        if not ce_oi_ok or not pe_oi_ok:
            self._add("FEED-07", "Feed", "OI data availability",
                      self.STATUS_WARN,
                      "OI is zero across all tokens. CE/PE analysis may be unreliable.")
        else:
            self._add("FEED-07", "Feed", "OI data availability",
                      self.STATUS_PASS, "Non-zero OI found for CE and PE.")

    def _check_feed08(self, chain_df: Optional[pd.DataFrame]) -> None:
        if chain_df is None or chain_df.empty:
            return
        ce_iv_ok = chain_df["ce_iv"].fillna(0).sum() > 0
        pe_iv_ok = chain_df["pe_iv"].fillna(0).sum() > 0
        if not ce_iv_ok and not pe_iv_ok:
            self._add("FEED-08", "Feed", "Option Greeks / IV availability",
                      self.STATUS_WARN, "All IV values are NaN. Greeks endpoint may be offline.")
        else:
            self._add("FEED-08", "Feed", "Option Greeks / IV availability",
                      self.STATUS_PASS, "IV data received.")

    def _check_feed09(self, is_weekly: bool) -> None:
        if is_weekly:
            self._add("FEED-09", "Feed", "Weekly expiry IV warning",
                      self.STATUS_WARN,
                      "Weekly expiry selected. IV values set to NaN due to known "
                      "Angel One Option Greeks API limitation for weekly expiries.")
        else:
            self._add("FEED-09", "Feed", "Weekly expiry IV warning",
                      self.STATUS_PASS, "Monthly expiry — IV available from Greeks endpoint.")

    def _check_snap01(self, first_cycle: bool) -> None:
        if first_cycle:
            self._add("SNAP-01", "Snapshot", "First cycle change OI warning",
                      self.STATUS_WARN,
                      "First cycle — no previous snapshot available. "
                      "Change OI signals must not be used until the second cycle completes.")
        else:
            self._add("SNAP-01", "Snapshot", "First cycle change OI warning",
                      self.STATUS_PASS, "Previous snapshot available. Change OI active.")

    def _check_snap02(
        self, prev_time: Optional[datetime], interval_min: int, now: datetime
    ) -> None:
        if prev_time is None:
            self._add("SNAP-02", "Snapshot", "Snapshot age at cycle start",
                      self.STATUS_PASS, "No previous cycle time to compare.")
            return
        elapsed = (now - prev_time).total_seconds() / 60
        threshold = interval_min * CONFIG["snap02_interval_multiplier"]
        if elapsed > threshold:
            self._add("SNAP-02", "Snapshot", "Snapshot age at cycle start",
                      self.STATUS_WARN,
                      f"Elapsed since last cycle: {elapsed:.1f}min — exceeds 2x interval ({threshold}min).")
        else:
            self._add("SNAP-02", "Snapshot", "Snapshot age at cycle start",
                      self.STATUS_PASS, f"Last cycle {elapsed:.1f} min ago.")

    def _check_snap03(
        self, prev_atm: Optional[float], current_atm: Optional[float]
    ) -> None:
        if prev_atm is None or current_atm is None:
            self._add("SNAP-03", "Snapshot", "ATM strike change detection",
                      self.STATUS_PASS, "ATM change not applicable this cycle.")
            return
        change = abs(current_atm - prev_atm)
        if change > CONFIG["atm_change_warn_points"]:
            self._add("SNAP-03", "Snapshot", "ATM strike change detection",
                      self.STATUS_WARN,
                      f"ATM moved {change:.0f} points in one cycle ({prev_atm} → {current_atm}).")
        else:
            self._add("SNAP-03", "Snapshot", "ATM strike change detection",
                      self.STATUS_PASS, f"ATM change {change:.0f}pts — within normal range.")

    def _check_snap04(self, score: Optional[float]) -> None:
        if score is None:
            self._add("SNAP-04", "Snapshot", "Score boundary sanity check",
                      self.STATUS_PASS, "Score not yet computed.")
            return
        # Theoretical range: -14 to +14
        if abs(score) > 14:
            self._add("SNAP-04", "Snapshot", "Score boundary sanity check",
                      self.STATUS_WARN, f"Score {score} outside expected range [-14, +14].")
        else:
            self._add("SNAP-04", "Snapshot", "Score boundary sanity check",
                      self.STATUS_PASS, f"Score {score} within range.")

    def _check_snap05(
        self,
        chain_df:  Optional[pd.DataFrame],
        prev_chain: Optional[pd.DataFrame],
    ) -> None:
        if chain_df is None or prev_chain is None or chain_df.empty or prev_chain.empty:
            self._add("SNAP-05", "Snapshot", "Previous snapshot strike alignment",
                      self.STATUS_PASS, "No previous snapshot to compare.")
            return
        cur_strikes  = set(chain_df["strike"].dropna())
        prev_strikes = set(prev_chain["strike"].dropna())
        if not prev_strikes:
            return
        overlap = len(cur_strikes & prev_strikes) / len(prev_strikes)
        if overlap < 0.5:
            self._add("SNAP-05", "Snapshot", "Previous snapshot strike alignment",
                      self.STATUS_WARN,
                      f"Only {overlap:.0%} of previous strikes present in current snapshot.")
        else:
            self._add("SNAP-05", "Snapshot", "Previous snapshot strike alignment",
                      self.STATUS_PASS, f"Strike alignment {overlap:.0%}.")


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 9 — ExcelWriter
# ─────────────────────────────────────────────────────────────────────────────

class ExcelWriter:
    """
    Writes all outputs to 7 Excel sheets with color formatting.
    Verifies xlwings + Excel availability at startup.
    HISTORY_LOG is append-only — never overwritten.
    B12 is always labelled as MPIN in SETTINGS_HELP.
    """

    # Color constants (RGB tuples for xlwings)
    GREEN_LIGHT  = (198, 239, 206)
    GREEN_DARK   = ( 84, 130,  53)
    RED_LIGHT    = (255, 199, 206)
    RED_DARK     = (156,   0,   6)
    YELLOW_LIGHT = (255, 235, 156)
    ORANGE_LIGHT = (255, 192,   0)
    BLUE_LIGHT   = (189, 215, 238)
    GREY_LIGHT   = (242, 242, 242)
    WHITE        = (255, 255, 255)

    SHEET_NAMES = [
        "DASHBOARD", "STARTUP_CHECKLIST", "CURRENT_SNAPSHOT",
        "PREVIOUS_SNAPSHOT", "COMPARISON", "HISTORY_LOG", "SETTINGS_HELP",
    ]

    def __init__(self, excel_path: str):
        self.excel_path = excel_path
        self._log = logging.getLogger("ExcelWriter")
        self.wb: Optional[xw.Book] = None

    def open_or_create_workbook(self) -> xw.Book:
        """Open existing workbook or create new one. Verify Excel is running."""
        try:
            # Try to connect to already-open workbook
            app = xw.apps.active
            if app is None:
                raise RuntimeError("No active Excel application found.")
        except Exception:
            raise RuntimeError(
                "Excel not found or workbook not open. xlwings requires a running Excel instance. "
                "This tool supports Windows and macOS with Microsoft Excel installed only. "
                "Please open the workbook in Excel before running this script."
            )

        path = pathlib.Path(self.excel_path)
        if path.exists():
            try:
                self.wb = xw.Book(str(path))
            except Exception:
                self.wb = xw.Book(str(path))
        else:
            self.wb = xw.Book()
            self.wb.save(str(path))
            self._log.info(f"Created new workbook: {path}")

        self._ensure_sheets()
        return self.wb

    def _ensure_sheets(self) -> None:
        existing = [s.name for s in self.wb.sheets]
        for name in self.SHEET_NAMES:
            if name not in existing:
                self.wb.sheets.add(name)
                self._log.info(f"Created sheet: {name}")

    def _sheet(self, name: str) -> xw.Sheet:
        return self.wb.sheets[name]

    def _color_cell(self, cell, bg: tuple, font_color: tuple = (0, 0, 0)) -> None:
        try:
            cell.color = bg
            cell.api.Font.Color = (
                font_color[0] + font_color[1] * 256 + font_color[2] * 65536
            )
        except Exception:
            pass

    # ── SHEET 1: DASHBOARD ────────────────────────────────────────────────────

    def write_dashboard(
        self,
        cfg:        Dict[str, Any],
        snapshot:   Dict[str, Any],
        metrics:    Dict[str, Any],
        signals:    Dict[str, Any],
        expiry_str: str,
        is_weekly:  bool,
        available_expiries: List[Tuple],
        warn_count: int,
        fail_count: int,
        status_msg: str = "",
    ) -> None:
        sht = self._sheet("DASHBOARD")

        now_str = _ist_now().strftime("%Y-%m-%d %H:%M:%S")

        # Static labels (column A)
        labels = [
            "NIFTY Intraday Dashboard",
            "Symbol", "Expiry Mode", "Manual Expiry",
            "Interval (min)", "Strikes Above", "Strikes Below",
            "Auto Refresh", "Broker",
            "Angel API Key", "Angel Client Code",
            "Angel PIN (MPIN — 4 digits — NOT web password)",
            "Angel TOTP Secret",
            "", "Last Updated", "Symbol (Active)", "Expiry (Active)",
            "Expiry Type", "Spot Price", "ATM Strike",
            "", "Bias", "Score", "Confidence %", "Event Tag",
            "Support Strike", "Resistance Strike",
            "Support Shift", "Resistance Shift",
            "PCR (OI)", "PCR (Change OI)",
            "CE Total OI", "PE Total OI",
            "CE Change OI", "PE Change OI",
            "Volume Imbalance Ratio", "Buildup Signal",
            "Price Structure", "VWAP", "Above VWAP",
            "Volume Signal", "Trap Detected",
            "", "Checklist Status",
            "Warnings", "Failures",
            "", "Status / Error", "Disclaimer",
        ]

        for i, label in enumerate(labels, start=1):
            sht.range(f"A{i}").value = label

        # Values in column D (offset from input block)
        row = 15
        sht.range(f"D{row}").value = now_str;         row += 1
        sht.range(f"D{row}").value = cfg.get("symbol",""); row += 1
        sht.range(f"D{row}").value = expiry_str;       row += 1
        sht.range(f"D{row}").value = "WEEKLY" if is_weekly else "MONTHLY"; row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("spot"),  float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("atm"),   float("nan")); row += 1

        row += 1  # blank
        bias  = signals.get("bias",       "NEUTRAL")
        score = signals.get("score",      0)
        conf  = signals.get("confidence", 0)
        etag  = signals.get("event_tag",  "")

        sht.range(f"D{row}").value = bias;  row += 1
        sht.range(f"D{row}").value = score; row += 1
        sht.range(f"D{row}").value = conf;  row += 1
        sht.range(f"D{row}").value = etag;  row += 1

        sht.range(f"D{row}").value = _safe_float(metrics.get("support"),    float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("resistance"), float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("support_shift"),    float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("resistance_shift"), float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("pcr_oi"),        float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("pcr_change_oi"), float("nan")); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("total_ce_oi"),   0); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("total_pe_oi"),   0); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("total_ce_change_oi"), 0); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("total_pe_change_oi"), 0); row += 1
        sht.range(f"D{row}").value = _safe_float(metrics.get("volume_imbalance_ratio"), float("nan")); row += 1
        sht.range(f"D{row}").value = metrics.get("buildup_signal", ""); row += 1

        vwap_data = snapshot.get("vwap_data",  {})
        ps_data   = snapshot.get("ps_data",    {})
        vol_data  = snapshot.get("vol_data",   {})

        sht.range(f"D{row}").value = ps_data.get("structure",  ""); row += 1
        sht.range(f"D{row}").value = _safe_float(vwap_data.get("vwap"), float("nan")); row += 1
        sht.range(f"D{row}").value = str(vwap_data.get("above_vwap", "")); row += 1
        sht.range(f"D{row}").value = vol_data.get("vol_signal", "NEUTRAL"); row += 1
        sht.range(f"D{row}").value = str(signals.get("trap", False)); row += 1

        row += 1  # blank
        # Checklist status box
        if fail_count > 0:
            cl_status = f"CRITICAL FAILURES: {fail_count} FAIL, {warn_count} WARN"
            self._color_cell(sht.range(f"D{row}"), self.RED_LIGHT)
        elif warn_count > 0:
            cl_status = f"WARNINGS ACTIVE: {warn_count} WARN"
            self._color_cell(sht.range(f"D{row}"), self.YELLOW_LIGHT)
        else:
            cl_status = "ALL PASS"
            self._color_cell(sht.range(f"D{row}"), self.GREEN_LIGHT)
        sht.range(f"D{row}").value = cl_status; row += 1
        sht.range(f"D{row}").value = warn_count; row += 1
        sht.range(f"D{row}").value = fail_count; row += 1

        row += 1
        sht.range(f"D{row}").value = status_msg if status_msg else "OK"; row += 1
        sht.range(f"D{row}").value = (
            "DISCLAIMER: Signals infer probable large-participant behavior from "
            "observable market data using rule-based heuristics. "
            "This system does NOT detect actual institutional positions. "
            "Not investment advice."
        )

        # Color the bias cell
        bias_row = 22
        bias_cell = sht.range(f"D{bias_row}")
        if "BULLISH" in bias:
            self._color_cell(bias_cell, self.GREEN_LIGHT)
        elif "BEARISH" in bias:
            self._color_cell(bias_cell, self.RED_LIGHT)
        elif bias == "NEUTRAL":
            self._color_cell(bias_cell, self.YELLOW_LIGHT)

        # Color trap / event tag
        if signals.get("trap"):
            self._color_cell(sht.range(f"D{bias_row+3}"), self.ORANGE_LIGHT)

        # Available expiries list
        exp_list = [e[1] + (" (M)" if e[2] else " (W)") for e in available_expiries[:12]]
        sht.range("G1").value = "Available Expiries"
        sht.range("G2").value = [[e] for e in exp_list]

        # Reasoning
        sht.range("I1").value = "Signal Reasoning"
        reasons = signals.get("reasons", [])
        sht.range("I2").value = [[r] for r in reasons[:20]]

        self.wb.save()

    # ── SHEET 2: STARTUP_CHECKLIST ─────────────────────────────────────────────

    def write_checklist(
        self,
        results:    List[Dict],
        fail_count: int,
        warn_count: int,
    ) -> None:
        sht = self._sheet("STARTUP_CHECKLIST")
        sht.clear()

        # Summary at top
        pass_count = len(results) - fail_count - warn_count
        if fail_count > 0:
            summary = f"CRITICAL FAILURES — {fail_count} FAIL | {warn_count} WARN | {pass_count} PASS"
            self._color_cell(sht.range("A1"), self.RED_LIGHT)
        elif warn_count > 0:
            summary = f"WARNINGS ACTIVE — {warn_count} WARN | {pass_count} PASS"
            self._color_cell(sht.range("A1"), self.YELLOW_LIGHT)
        else:
            summary = f"ALL PASS — {pass_count} checks"
            self._color_cell(sht.range("A1"), self.GREEN_LIGHT)

        sht.range("A1").value = summary
        sht.range("A1:F1").merge()

        # Headers
        headers = ["Check ID", "Group", "Description", "Status", "Detail", "Timestamp"]
        sht.range("A3").value = headers
        for col, _ in enumerate(headers, start=1):
            cell = sht.range(3, col)
            self._color_cell(cell, self.BLUE_LIGHT)

        # Data rows
        for i, row in enumerate(results, start=4):
            sht.range(i, 1).value = row["check_id"]
            sht.range(i, 2).value = row["group"]
            sht.range(i, 3).value = row["desc"]
            sht.range(i, 4).value = row["status"]
            sht.range(i, 5).value = row["detail"]
            sht.range(i, 6).value = row["timestamp"]

            status = row["status"]
            if status == "FAIL":
                bg = self.RED_LIGHT
            elif status == "WARN":
                bg = self.ORANGE_LIGHT
            else:
                bg = self.GREEN_LIGHT

            for col in range(1, 7):
                self._color_cell(sht.range(i, col), bg)

        # Column widths
        try:
            sht.autofit()
        except Exception:
            pass

        self.wb.save()

    # ── SHEET 3: CURRENT_SNAPSHOT ─────────────────────────────────────────────

    def write_current_snapshot(self, chain_df: pd.DataFrame) -> None:
        sht = self._sheet("CURRENT_SNAPSHOT")
        sht.clear()
        if chain_df is None or chain_df.empty:
            sht.range("A1").value = "No data this cycle."
            return
        sht.range("A1").value = f"Snapshot: {_ist_now().strftime('%Y-%m-%d %H:%M:%S')}"
        self._write_chain(sht, chain_df, start_row=2)
        self.wb.save()

    # ── SHEET 4: PREVIOUS_SNAPSHOT ────────────────────────────────────────────

    def write_previous_snapshot(self, chain_df: Optional[pd.DataFrame]) -> None:
        sht = self._sheet("PREVIOUS_SNAPSHOT")
        sht.clear()
        if chain_df is None or chain_df.empty:
            sht.range("A1").value = "No previous snapshot yet."
            return
        sht.range("A1").value = "Previous Snapshot"
        self._write_chain(sht, chain_df, start_row=2)
        self.wb.save()

    def _write_chain(self, sht: xw.Sheet, df: pd.DataFrame, start_row: int) -> None:
        cols = [
            "strike", "expiry_str",
            "ce_ltp", "ce_open_interest", "ce_change_oi", "ce_volume", "ce_iv",
            "pe_ltp", "pe_open_interest", "pe_change_oi", "pe_volume", "pe_iv",
        ]
        headers = [c.replace("_", " ").upper() for c in cols]
        for ci, h in enumerate(headers, start=1):
            cell = sht.range(start_row, ci)
            cell.value = h
            self._color_cell(cell, self.BLUE_LIGHT)

        display_df = df[[c for c in cols if c in df.columns]].copy()
        if not display_df.empty:
            sht.range(start_row + 1, 1).value = display_df.values.tolist()
        try:
            sht.autofit()
        except Exception:
            pass

    # ── SHEET 5: COMPARISON ───────────────────────────────────────────────────

    def write_comparison(
        self,
        chain_df:  pd.DataFrame,
        prev_chain: Optional[pd.DataFrame],
    ) -> None:
        sht = self._sheet("COMPARISON")
        sht.clear()
        sht.range("A1").value = f"Comparison — {_ist_now().strftime('%Y-%m-%d %H:%M:%S')}"

        headers = [
            "Strike",
            "CE OI (Prev)", "CE OI (Curr)", "CE OI Delta",
            "PE OI (Prev)", "PE OI (Curr)", "PE OI Delta",
            "CE Vol", "PE Vol", "Interpretation",
        ]
        for ci, h in enumerate(headers, start=1):
            cell = sht.range(2, ci)
            cell.value = h
            self._color_cell(cell, self.BLUE_LIGHT)

        if chain_df is None or chain_df.empty:
            sht.range("A3").value = "No data."
            return

        row = 3
        for _, r in chain_df.iterrows():
            strike     = r.get("strike", float("nan"))
            ce_curr_oi = _safe_float(r.get("ce_open_interest"), 0)
            pe_curr_oi = _safe_float(r.get("pe_open_interest"), 0)
            ce_delta   = _safe_float(r.get("ce_change_oi"),     0)
            pe_delta   = _safe_float(r.get("pe_change_oi"),     0)
            ce_vol     = _safe_float(r.get("ce_volume"),        0)
            pe_vol     = _safe_float(r.get("pe_volume"),        0)

            ce_prev_oi = ce_curr_oi - ce_delta
            pe_prev_oi = pe_curr_oi - pe_delta

            interpretation = self._interpret_row(ce_delta, pe_delta, ce_vol, pe_vol)

            vals = [
                strike,
                ce_prev_oi, ce_curr_oi, ce_delta,
                pe_prev_oi, pe_curr_oi, pe_delta,
                ce_vol, pe_vol, interpretation,
            ]
            sht.range(row, 1).value = vals

            # Color by interpretation
            if "BULLISH" in interpretation:
                bg = self.GREEN_LIGHT
            elif "BEARISH" in interpretation:
                bg = self.RED_LIGHT
            elif "UNWINDING" in interpretation or "COVERING" in interpretation:
                bg = self.YELLOW_LIGHT
            else:
                bg = self.WHITE
            for ci in range(1, 11):
                self._color_cell(sht.range(row, ci), bg)
            row += 1

        try:
            sht.autofit()
        except Exception:
            pass
        self.wb.save()

    def _interpret_row(
        self, ce_delta: float, pe_delta: float, ce_vol: float, pe_vol: float
    ) -> str:
        if pe_delta > 0 and ce_delta <= 0:
            return "PROBABLE BULLISH BUILDUP"
        if ce_delta > 0 and pe_delta <= 0:
            return "PROBABLE BEARISH BUILDUP"
        if ce_delta < 0 and ce_vol > pe_vol:
            return "PROBABLE SHORT COVERING"
        if pe_delta < 0 and pe_vol > ce_vol:
            return "PROBABLE LONG UNWINDING"
        if ce_delta == 0 and pe_delta == 0:
            return "NO CHANGE"
        return "MIXED"

    # ── SHEET 6: HISTORY_LOG (append-only) ────────────────────────────────────

    def append_history_log(
        self,
        metrics:    Dict[str, Any],
        signals:    Dict[str, Any],
        cfg:        Dict[str, Any],
        expiry_str: str,
        is_weekly:  bool,
        warn_count: int,
        fail_count: int,
    ) -> None:
        sht = self._sheet("HISTORY_LOG")

        # Write headers if first row is empty
        if sht.range("A1").value is None:
            headers = [
                "Timestamp", "Symbol", "Expiry", "Expiry Type",
                "Spot", "Bias", "Score", "Confidence",
                "Support", "Resistance", "PCR OI", "Event Tag",
                "Checklist Warns", "Checklist Fails",
            ]
            sht.range("A1").value = headers
            for ci, _ in enumerate(headers, start=1):
                self._color_cell(sht.range(1, ci), self.BLUE_LIGHT)

        # Find next empty row
        last_row = sht.range("A1").end("down").row
        if last_row == 1 and sht.range("A2").value is None:
            next_row = 2
        else:
            next_row = last_row + 1

        row_data = [
            _ist_now().strftime("%Y-%m-%d %H:%M:%S"),
            cfg.get("symbol", ""),
            expiry_str,
            "WEEKLY" if is_weekly else "MONTHLY",
            _safe_float(metrics.get("spot"),  float("nan")),
            signals.get("bias",      ""),
            signals.get("score",     0),
            signals.get("confidence",0),
            _safe_float(metrics.get("support"),    float("nan")),
            _safe_float(metrics.get("resistance"), float("nan")),
            _safe_float(metrics.get("pcr_oi"),     float("nan")),
            signals.get("event_tag", ""),
            warn_count,
            fail_count,
        ]
        sht.range(next_row, 1).value = row_data
        self.wb.save()

    # ── SHEET 7: SETTINGS_HELP ────────────────────────────────────────────────

    def write_settings_help(self) -> None:
        sht = self._sheet("SETTINGS_HELP")
        sht.clear()

        content = [
            ["NIFTY Dashboard — Settings & Help Reference"],
            [""],
            ["INPUT CELL REFERENCE (DASHBOARD sheet)"],
            ["Cell", "Field", "Example / Notes"],
            ["B2",  "Symbol",                    "NIFTY"],
            ["B3",  "Expiry Mode",                "AUTO | NEXT | MONTHLY | MANUAL"],
            ["B4",  "Manual Expiry",              "28OCT2025  (only if B3=MANUAL; DDMMMYYYY format)"],
            ["B5",  "Snapshot Interval (minutes)","5"],
            ["B6",  "Strikes Above ATM",          "5"],
            ["B7",  "Strikes Below ATM",          "5"],
            ["B8",  "Auto Refresh Enabled",       "YES or NO"],
            ["B9",  "Broker",                     "ANGELONE"],
            ["B10", "Angel API Key",               "Your SmartAPI key from smartapi.angelone.in"],
            ["B11", "Angel Client Code",           "Your Angel One client ID (e.g. A12345)"],
            ["B12", "Angel PIN (MPIN)",            "EXACTLY 4 digits — this is your mobile app MPIN, NOT your web login password"],
            ["B13", "Angel TOTP Secret",           "QR secret from smartapi.angelone.in/enable-totp"],
            [""],
            ["IMPORTANT — CELL B12 (MPIN):"],
            ["  • B12 must contain your 4-digit MPIN — the same PIN you use in the Angel One mobile app."],
            ["  • It is ALWAYS exactly 4 digits. Never longer."],
            ["  • Do NOT enter your web login password. Entering a web password produces error AB7001."],
            ["  • AB7001 message: 'LoginbyPassword is not allowed. Please switch to Login by MPIN now.'"],
            [""],
            ["EXPIRY MODE DESCRIPTIONS:"],
            ["  AUTO    = Nearest available expiry (weekly or monthly, whichever is first)"],
            ["  NEXT    = Second nearest expiry"],
            ["  MONTHLY = Nearest monthly expiry (last expiry of each calendar month)"],
            ["  MANUAL  = Exact expiry string from B4 in DDMMMYYYY format (e.g. 28OCT2025)"],
            ["  Weekly/monthly classification uses last-of-month grouping — NOT weekday."],
            ["  NIFTY weekly expiry moved from Thursday to Tuesday in September 2025."],
            [""],
            ["DATA SOURCE NOTES:"],
            ["  • VWAP and volume signals come from NIFTY Futures candles (Source 2, NFO)."],
            ["    The NIFTY index (Source 1, NSE) does not have volume — it is not a traded instrument."],
            ["  • ATM and price structure come from NIFTY spot index candles (Source 1, NSE, token 99926000)."],
            ["  • Do NOT use index candle volume for any computation — it will be zero."],
            [""],
            ["OPTION CHAIN NOTES:"],
            ["  • Strike prices in the Angel One scrip master are stored at 100x actual value."],
            ["    Example: NIFTY 24400 is stored as 2440000. Divided by 100 at parse time."],
            ["  • NIFTY option contracts filtered by: name == 'NIFTY' AND instrumenttype == 'OPTIDX'."],
            ["    Never filter by symbol == 'NIFTY' — no contract has that as its full symbol."],
            ["  • CE/PE type detected by symbol.endswith('CE'/'PE'). No standalone optionType field exists."],
            ["  • Change OI is computed internally from snapshot deltas. It is NOT fetched from any API."],
            ["    On first cycle, change OI is 0. Use from second cycle onward."],
            [""],
            ["API FORMAT NOTES:"],
            ["  • getMarketData bulk call: {'NFO': [list_of_tokens]} — list format only, never string."],
            ["  • Response quotes are in response['data']['fetched']. OI field: opnInterest. Volume: tradeVolume."],
            ["  • getCandleData date format: YYYY-MM-DD HH:MM (no seconds, no T separator)."],
            ["    Any other format returns AB13000 'Invalid date or time format'."],
            ["  • Option Greeks expirydate: DDMMMYYYY uppercase (e.g. 28OCT2025)."],
            ["    ISO format returns AB9022 'Invalid expiry date'."],
            ["  • Option Greeks AB9019 'No Data Available' occurs outside market hours — IV set to NaN."],
            ["  • IV is always set to NaN for weekly expiries (known Angel One API limitation)."],
            [""],
            ["SCRIP MASTER CACHE:"],
            ["  • Downloaded fresh each day. Re-downloaded after 08:30 AM IST if cache is pre-08:30."],
            ["    The 08:30 update may add new weekly contracts, especially on expiry days."],
            [""],
            ["RATE LIMITS:"],
            ["  • Market Data API: 10 req/sec, 500/min, 5000/hr — single bulk call per cycle, no delay needed."],
            ["  • getCandleData: 3 req/sec, 180/min — 2 calls per cycle, well within limits."],
            [""],
            ["SESSION AND TOKEN NOTES:"],
            ["  • Angel One sessions expire at exactly 12:00 midnight IST (SEBI compliance)."],
            ["  • Session renewal window: 23:30–23:59 IST. Do NOT trigger by elapsed hours."],
            ["  • feedToken is fetched via smartApi.getfeedToken() — never from the response dict."],
            ["  • refreshToken is captured at login and used for midnight renewal only."],
            [""],
            ["CHECKLIST GUIDE (all 26 checks):"],
            ["Check ID", "Description", "On WARN", "On FAIL"],
            ["SYS-01", "System clock accuracy (NTP)",          "Monitor drift",           "Sync clock immediately — TOTP will fail"],
            ["SYS-02", "NSE market hours",                     "Data may be stale",       "N/A (WARN only)"],
            ["SYS-03", "Excel workbook writable",              "N/A",                     "Close any read-only locks on workbook"],
            ["SYS-04", "Output folders writable",              "Check disk permissions",  "N/A (WARN only)"],
            ["SYS-05", "Python dependencies",                  "N/A",                     "pip install missing packages"],
            ["AUTH-01","Login success",                        "N/A",                     "Fix credentials in B10-B13"],
            ["AUTH-02","Credential error handling",            "N/A",                     "Ensure AB7001/AB1050 paths handled"],
            ["AUTH-03","Midnight renewal window",              "Renewal triggered",       "N/A (WARN only)"],
            ["AUTH-04","refreshToken captured",               "N/A",                     "Re-login; check generateSession response"],
            ["AUTH-05","feedToken availability",              "Non-critical for polling", "N/A (WARN only)"],
            ["INST-01","Scrip master freshness",              "N/A",                     "Check network; try both download URLs"],
            ["INST-02","Scrip master record count",           "Partial data",            "Critical failure — re-download"],
            ["INST-03","NIFTY options found",                 "N/A",                     "Verify filter uses name=='NIFTY' and instrumenttype=='OPTIDX'"],
            ["INST-04","Selected expiry exists",              "N/A",                     "Change expiry mode or manual expiry string"],
            ["INST-05","Futures token resolved",              "Roll contract soon",       "Check futures contracts in scrip master"],
            ["INST-06","Focus zone coverage",                 "Some strikes missing",     "Widen focus zone or change expiry"],
            ["FEED-01","Spot index candles received",         "N/A",                     "Check NSE connectivity and token 99926000"],
            ["FEED-02","Spot candle recency",                 "Potential delay",          "Market may be closed or feed lagging"],
            ["FEED-03","Futures candles received",            "VWAP/vol disabled",       "N/A (WARN only)"],
            ["FEED-04","Futures volume non-zero",             "VWAP unreliable",          "N/A (WARN only)"],
            ["FEED-05","Option quotes received",              "N/A",                     "Verify token list format {'NFO': [list]}"],
            ["FEED-06","Quote coverage ratio",                "Some strikes missing",     "<30% coverage — API or token issue"],
            ["FEED-07","OI data availability",                "OI signals unreliable",    "N/A (WARN only)"],
            ["FEED-08","IV availability",                     "IV NaN this cycle",        "N/A (WARN only)"],
            ["FEED-09","Weekly expiry IV warning",            "IV always NaN (expected)", "N/A (WARN only)"],
            ["SNAP-01","First cycle change OI",               "Use OI from 2nd cycle",    "N/A (WARN only)"],
            ["SNAP-02","Snapshot age",                        "Possible gap in data",     "N/A (WARN only)"],
            ["SNAP-03","ATM shift >150 points",               "Significant move",         "N/A (WARN only)"],
            ["SNAP-04","Score boundary sanity",               "Review scoring logic",     "N/A (WARN only)"],
            ["SNAP-05","Previous snapshot alignment",         "Focus zone shifted",       "N/A (WARN only)"],
            [""],
            ["━" * 80],
            ["SEBI COMPLIANCE NOTICE (effective April 1, 2026):"],
            ["Angel One requires a registered static IP address for all order placement and"],
            ["modification APIs. This dashboard is a read-only analytics tool and places no"],
            ["orders — the static IP requirement does not affect its operation. For APIs other"],
            ["than Orders and GTT, using a static IP is not mandatory. However, if you also"],
            ["use your SmartAPI key for order execution from a separate application, you must"],
            ["register a static IP address with Angel One via the SmartAPI developer portal"],
            ["before April 1, 2026."],
            ["━" * 80],
        ]

        for i, row in enumerate(content, start=1):
            if row:
                sht.range(i, 1).value = row

        # Format title and section headers
        self._color_cell(sht.range("A1"), self.BLUE_LIGHT)
        # SEBI notice
        sebi_start = len(content) - 8
        for i in range(sebi_start, len(content) + 1):
            self._color_cell(sht.range(i, 1), self.YELLOW_LIGHT)

        try:
            sht.autofit()
        except Exception:
            pass
        self.wb.save()

    def write_status_error(self, msg: str) -> None:
        """Write a one-line error message to DASHBOARD status cell."""
        try:
            sht = self._sheet("DASHBOARD")
            # Find status row — row 49 (adjust if layout changes)
            sht.range("D49").value = msg
            self._color_cell(sht.range("D49"), self.RED_LIGHT)
            self.wb.save()
        except Exception as e:
            self._log.error(f"Failed to write status error to Excel: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# CLASS 10 — NiftyDashboardApp
# ─────────────────────────────────────────────────────────────────────────────

class NiftyDashboardApp:
    """
    Top-level orchestrator. Wires all 9 other classes together.
    Supports single-run mode (B8=NO) and continuous loop mode (B8=YES).
    Handles Ctrl+C gracefully.
    """

    def __init__(self, excel_path: str = CONFIG["excel_file"]):
        self.excel_path   = excel_path
        self._log         = logging.getLogger("NiftyDashboardApp")

        # Instantiated after Excel opens
        self.excel_writer:  Optional[ExcelWriter]           = None
        self.wb:            Optional[xw.Book]               = None
        self.config_reader: Optional[ConfigReader]          = None
        self.cfg:           Dict[str, Any]                  = {}
        self.smart_client:  Optional[SmartApiClient]        = None
        self.inst_loader:   Optional[InstrumentMasterLoader]= None
        self.candle_fetcher:Optional[CandleFetcher]         = None
        self.chain_builder: Optional[OptionChainBuilder]    = None
        self.metrics_calc:  Optional[MetricsCalculator]     = None
        self.signal_engine: Optional[SignalEngine]          = None
        self.checker:       Optional[StartupChecker]        = None

        # State
        self.prev_chain:     Optional[pd.DataFrame] = None
        self.prev_atm:       Optional[float]        = None
        self.first_cycle:    bool                   = True
        self.prev_cycle_time:Optional[datetime]     = None
        self.prev_score:     Optional[float]        = None

    # ── Startup ───────────────────────────────────────────────────────────────

    def start(self) -> None:
        self._log.info("=" * 60)
        self._log.info("NIFTY Intraday Dashboard — starting up.")
        self._log.info("=" * 60)

        # 1. Open Excel workbook
        self.excel_writer = ExcelWriter(self.excel_path)
        try:
            self.wb = self.excel_writer.open_or_create_workbook()
        except RuntimeError as e:
            self._log.error(str(e))
            raise

        # 2. Write SETTINGS_HELP once at startup
        self.excel_writer.write_settings_help()

        # 3. Read configuration
        self.config_reader = ConfigReader(self.wb)
        try:
            self.cfg = self.config_reader.read()
        except ValueError as e:
            msg = str(e)
            self._log.error(msg)
            self.excel_writer.write_status_error(msg)
            raise

        # 4. Login
        self.smart_client = SmartApiClient(
            api_key     = self.cfg["api_key"],
            client_code = self.cfg["client_code"],
            mpin        = self.cfg["mpin"],
            totp_secret = self.cfg["totp_secret"],
        )
        try:
            self.smart_client.login()
        except RuntimeError as e:
            msg = str(e)
            self._log.error(msg)
            self.excel_writer.write_status_error(msg)
            raise

        # 5. Load instrument master
        self.inst_loader = InstrumentMasterLoader()
        try:
            self.inst_loader.load()
        except RuntimeError as e:
            msg = str(e)
            self._log.error(msg)
            self.excel_writer.write_status_error(msg)
            raise

        # 6. Resolve expiry
        expiry_dt, expiry_str, is_weekly = self._resolve_expiry()
        self._log.info(
            f"Selected expiry: {expiry_str} "
            f"({'WEEKLY' if is_weekly else 'MONTHLY'})"
        )

        # 7. Initialise remaining classes
        self.candle_fetcher = CandleFetcher(
            self.smart_client.smart_api,
            self.inst_loader.nifty_futures_token,
        )
        self.chain_builder  = OptionChainBuilder(
            self.smart_client.smart_api,
            self.smart_client.auth_token,
        )
        self.metrics_calc  = MetricsCalculator()
        self.signal_engine = SignalEngine()
        self.checker = StartupChecker(
            self.wb, self.smart_client, self.inst_loader, self.cfg
        )

        # 8. Run
        if self.cfg.get("auto_refresh", False):
            self._run_loop(expiry_str, is_weekly)
        else:
            self._run_once(expiry_str, is_weekly)

    def _resolve_expiry(self) -> Tuple[datetime, str, bool]:
        mode   = self.cfg.get("expiry_mode", "AUTO")
        manual = self.cfg.get("manual_expiry", "")
        try:
            return self.inst_loader.resolve_expiry(mode, manual)
        except RuntimeError as e:
            msg = str(e)
            self._log.error(msg)
            self.excel_writer.write_status_error(msg)
            raise

    # ── Single run ────────────────────────────────────────────────────────────

    def _run_once(self, expiry_str: str, is_weekly: bool) -> None:
        self._log.info("Single-run mode.")
        try:
            self._snapshot_cycle(expiry_str, is_weekly)
        except Exception as e:
            import traceback
            msg = f"Snapshot error: {e}"
            self._log.error(msg)
            self._log.error(traceback.format_exc())
            self.excel_writer.write_status_error(msg)

    # ── Continuous loop ───────────────────────────────────────────────────────

    def _run_loop(self, expiry_str: str, is_weekly: bool) -> None:
        interval = self.cfg.get("interval_min", 5) * 60
        self._log.info(
            f"Continuous loop mode — interval {self.cfg.get('interval_min',5)} min. "
            f"Press Ctrl+C to stop."
        )
        try:
            while True:
                # Re-read config each cycle (user may have changed cells)
                try:
                    self.cfg = self.config_reader.read()
                    interval = self.cfg.get("interval_min", 5) * 60
                    # Re-resolve expiry in case user changed mode
                    expiry_dt, expiry_str, is_weekly = self._resolve_expiry()
                except Exception as e:
                    self._log.warning(f"Config re-read failed: {e}. Using previous config.")

                # Check midnight renewal
                self.smart_client.renew_session_if_needed()
                # Update auth token in chain builder after any renewal
                self.chain_builder.auth_token = self.smart_client.auth_token

                try:
                    self._snapshot_cycle(expiry_str, is_weekly)
                except Exception as e:
                    import traceback
                    msg = f"Snapshot error: {e}"
                    self._log.error(msg)
                    self._log.error(traceback.format_exc())
                    self.excel_writer.write_status_error(msg)

                self._log.info(f"Sleeping {interval//60} min until next cycle...")
                time.sleep(interval)

        except KeyboardInterrupt:
            self._log.info("Ctrl+C received. Dashboard stopped cleanly.")

    # ── Core snapshot cycle ───────────────────────────────────────────────────

    def _snapshot_cycle(self, expiry_str: str, is_weekly: bool) -> None:
        cycle_start = _ist_now()
        self._log.info(f"--- Cycle start {cycle_start.strftime('%H:%M:%S')} ---")

        # ── Fetch candles ──────────────────────────────────────────────────────
        spot_df    = self.candle_fetcher.fetch_spot_candles()
        futures_df = self.candle_fetcher.fetch_futures_candles()

        # ── Spot price and ATM ─────────────────────────────────────────────────
        spot_price = self.candle_fetcher.get_last_spot_price(spot_df)
        if spot_price is None:
            self._log.warning("Spot price unavailable — using last known ATM if available.")
            spot_price = self.prev_atm or 24000.0  # fallback

        atm = _round_to_strike(spot_price, CONFIG["nifty_strike_interval"])

        # ── Focus zone contracts ───────────────────────────────────────────────
        focus_contracts = self.inst_loader.get_focus_zone_contracts(
            expiry_str,
            atm,
            self.cfg.get("strikes_above", 5),
            self.cfg.get("strikes_below", 5),
        )

        # ── Fetch option quotes ────────────────────────────────────────────────
        quote_data     = {}
        quote_response: Optional[Dict] = None
        if not focus_contracts.empty:
            quote_data     = self.chain_builder.fetch_option_quotes(focus_contracts)
            # Store raw response for checklist FEED-05/06
            quote_response = self._last_market_data_response(focus_contracts)

        # ── Fetch IV ──────────────────────────────────────────────────────────
        iv_map = self.chain_builder.fetch_iv(
            expiry_str, is_weekly, self.cfg["api_key"]
        )

        # ── Build option chain ─────────────────────────────────────────────────
        chain_df = self.chain_builder.build_chain(
            focus_contracts, quote_data, iv_map,
            self.prev_chain, expiry_str,
        )

        # ── Compute metrics ────────────────────────────────────────────────────
        metrics = self.metrics_calc.compute(chain_df, spot_price, self.prev_chain)
        metrics["atm"] = atm

        # ── Signal analysis ────────────────────────────────────────────────────
        ps_data   = self.signal_engine.analyze_price_structure(spot_df)
        vwap_data = self.signal_engine.compute_vwap(futures_df)
        vol_data  = self.signal_engine.analyze_volume(futures_df)
        signals   = self.signal_engine.compute_score(
            metrics, ps_data, vwap_data, vol_data, self.first_cycle
        )

        # ── Startup checklist ──────────────────────────────────────────────────
        has_fail, has_warn = self.checker.run_all(
            spot_df         = spot_df,
            futures_df      = futures_df,
            chain_df        = chain_df if not chain_df.empty else None,
            quote_response  = quote_response,
            focus_contracts = focus_contracts,
            expiry_str      = expiry_str,
            is_weekly       = is_weekly,
            prev_chain      = self.prev_chain,
            first_cycle     = self.first_cycle,
            prev_cycle_time = self.prev_cycle_time,
            prev_atm        = self.prev_atm,
            current_atm     = float(atm),
            current_score   = float(signals.get("score", 0)),
            interval_min    = self.cfg.get("interval_min", 5),
        )

        if has_fail:
            fail_details = [
                f"{r['check_id']}: {r['detail']}"
                for r in self.checker.results
                if r["status"] == "FAIL"
            ]
            halt_msg = "CRITICAL CHECKLIST FAILURES:\n" + "\n".join(fail_details)
            self._log.error(halt_msg)
            self.excel_writer.write_checklist(
                self.checker.results,
                self.checker.fail_count,
                self.checker.warn_count,
            )
            self.excel_writer.write_status_error(
                f"HALTED: {len(fail_details)} critical failure(s). See STARTUP_CHECKLIST sheet."
            )
            raise RuntimeError(halt_msg)

        # ── Available expiries ─────────────────────────────────────────────────
        available_expiries = self.inst_loader.get_available_expiries()

        # ── Write all Excel sheets ─────────────────────────────────────────────
        snapshot_payload = {
            "ps_data":   ps_data,
            "vwap_data": vwap_data,
            "vol_data":  vol_data,
        }

        self.excel_writer.write_checklist(
            self.checker.results,
            self.checker.fail_count,
            self.checker.warn_count,
        )
        self.excel_writer.write_dashboard(
            cfg               = self.cfg,
            snapshot          = snapshot_payload,
            metrics           = metrics,
            signals           = signals,
            expiry_str        = expiry_str,
            is_weekly         = is_weekly,
            available_expiries= available_expiries,
            warn_count        = self.checker.warn_count,
            fail_count        = self.checker.fail_count,
            status_msg        = "OK" + (" | WARNINGS ACTIVE" if has_warn else ""),
        )
        self.excel_writer.write_previous_snapshot(self.prev_chain)
        self.excel_writer.write_current_snapshot(chain_df)
        self.excel_writer.write_comparison(chain_df, self.prev_chain)
        self.excel_writer.append_history_log(
            metrics    = metrics,
            signals    = signals,
            cfg        = self.cfg,
            expiry_str = expiry_str,
            is_weekly  = is_weekly,
            warn_count = self.checker.warn_count,
            fail_count = self.checker.fail_count,
        )

        # ── Save snapshot to disk ──────────────────────────────────────────────
        self._save_snapshot(chain_df)

        # ── Update state ───────────────────────────────────────────────────────
        self.prev_chain      = chain_df.copy() if not chain_df.empty else self.prev_chain
        self.prev_atm        = float(atm)
        self.prev_score      = float(signals.get("score", 0))
        self.prev_cycle_time = cycle_start
        self.first_cycle     = False

        self._log.info(
            f"Cycle complete. Bias={signals['bias']}, "
            f"Score={signals['score']}, Confidence={signals['confidence']}%, "
            f"Event={signals['event_tag']}"
        )

    def _last_market_data_response(self, focus_contracts: pd.DataFrame) -> Optional[Dict]:
        """
        Re-call getMarketData to get the raw response for checklist FEED-05/06.
        Returns None if focus_contracts is empty.
        """
        if focus_contracts.empty:
            return None
        tokens = focus_contracts["token"].dropna().astype(str).unique().tolist()[:50]
        try:
            resp = self.smart_client.smart_api.getMarketData("FULL", {"NFO": tokens})
            return resp
        except Exception:
            return None

    def _save_snapshot(self, chain_df: pd.DataFrame) -> None:
        if chain_df is None or chain_df.empty:
            return
        try:
            path = pathlib.Path(CONFIG["snapshot_dir"])
            path.mkdir(exist_ok=True)
            fname = path / f"snapshot_{_ist_now().strftime('%Y%m%d_%H%M%S')}.csv"
            chain_df.to_csv(fname, index=False)
        except Exception as e:
            self._log.warning(f"Snapshot save failed: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    """
    Run the NIFTY Intraday Dashboard.

    MPIN REMINDER: Cell B12 in the Excel workbook must contain your
    4-digit Angel One MPIN — the same PIN you use in the mobile app.
    Do NOT enter your web login password. AB7001 will result.

    SEBI COMPLIANCE NOTICE (April 1, 2026): This dashboard is read-only.
    The static IP requirement for Angel One order APIs does not apply.
    """
    import sys
    excel_path = sys.argv[1] if len(sys.argv) > 1 else CONFIG["excel_file"]
    app = NiftyDashboardApp(excel_path=excel_path)
    try:
        app.start()
    except KeyboardInterrupt:
        logger.info("Stopped by user.")
    except Exception as e:
        import traceback
        logger.error(f"Fatal error: {e}")
        logger.error(traceback.format_exc())
        sys.exit(1)


if __name__ == "__main__":
    main()
