#!/usr/bin/env python3
"""Watchtower — lightweight market monitor for the OpenClaw trading pipeline.

Monitors registered watches (watches.json) — Han registers conditions via
strategy_tool.py. Polls data sources on an interval, evaluates conditions,
and POSTs to the OpenClaw hooks API when all conditions for a watch fire.
Han then wakes up and makes the qualitative go/no-go decision.

Run:  python3 watchtower.py
Stop: SIGTERM / SIGINT (systemd-friendly)
Reload config: SIGHUP
"""

from __future__ import annotations

import json
import logging
import os
import re
import signal
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import yaml

# Pipeline-local imports
sys.path.insert(0, str(Path(__file__).resolve().parent))
from indicators import latest_ema, latest_rsi

# ---------------------------------------------------------------------------
# Alpaca SDK imports
# ---------------------------------------------------------------------------
from alpaca.data.historical.crypto import CryptoHistoricalDataClient
from alpaca.data.requests import CryptoBarsRequest, CryptoLatestQuoteRequest
from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

# ---------------------------------------------------------------------------
# Globals
# ---------------------------------------------------------------------------
CONFIG: dict[str, Any] = {}
RUNNING = True
log = logging.getLogger("watchtower")

# Cache for expensive / rate-limited feeds
_feed_cache: dict[str, tuple[float, Any]] = {}


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
def load_config(path: str = None) -> dict:
    if path is None:
        path = str(Path(__file__).resolve().parent / "watchtower.yaml")
    with open(path) as f:
        return yaml.safe_load(f)


def load_env() -> None:
    """Load .env file into os.environ (setdefault — won't overwrite existing)."""
    env_file = Path.home() / ".openclaw" / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, val = line.partition("=")
                os.environ.setdefault(key.strip(), val.strip())


# ---------------------------------------------------------------------------
# Signal handlers
# ---------------------------------------------------------------------------
def handle_stop(signum, frame):
    global RUNNING
    log.info("Received signal %s, shutting down gracefully.", signum)
    RUNNING = False


def handle_reload(signum, frame):
    global CONFIG
    log.info("SIGHUP received — reloading config.")
    try:
        CONFIG = load_config()
        log.info("Config reloaded successfully.")
    except Exception as e:
        log.error("Config reload failed: %s", e)


# ---------------------------------------------------------------------------
# Data sources
# ---------------------------------------------------------------------------
def get_alpaca_data_client() -> CryptoHistoricalDataClient:
    key = os.environ.get("ALPACA_API_KEY")
    secret = os.environ.get("ALPACA_API_SECRET")
    if not key or not secret:
        raise RuntimeError("ALPACA_API_KEY and ALPACA_API_SECRET must be set")
    return CryptoHistoricalDataClient(key, secret)


def normalize_symbol(symbol: str) -> str:
    symbol = symbol.upper().strip()
    if "/" in symbol:
        return symbol
    symbol = symbol.replace("USD", "")
    return f"{symbol}/USD"


def fetch_bars(client: CryptoHistoricalDataClient, symbol: str,
               timeframe_str: str, n: int) -> list[dict]:
    """Fetch OHLCV bars from Alpaca. Returns list of dicts with open/high/low/close/volume/timestamp."""
    tf_map = {
        "1min": TimeFrame(1, TimeFrameUnit.Minute),
        "5min": TimeFrame(5, TimeFrameUnit.Minute),
        "15min": TimeFrame(15, TimeFrameUnit.Minute),
        "1h": TimeFrame(1, TimeFrameUnit.Hour),
        "4h": TimeFrame(4, TimeFrameUnit.Hour),
        "1d": TimeFrame(1, TimeFrameUnit.Day),
        "1day": TimeFrame(1, TimeFrameUnit.Day),
        "1week": TimeFrame(1, TimeFrameUnit.Week),
    }
    tf = tf_map.get(timeframe_str.lower())
    if not tf:
        raise ValueError(f"Unknown timeframe: {timeframe_str}")

    now = datetime.now(timezone.utc)
    # Request extra history to ensure we get `n` bars after filtering
    if "min" in timeframe_str.lower():
        mins = int(re.sub(r"[^0-9]", "", timeframe_str) or "1")
        start = now - timedelta(minutes=n * mins * 3)
    elif "h" in timeframe_str.lower():
        hrs = int(re.sub(r"[^0-9]", "", timeframe_str) or "1")
        start = now - timedelta(hours=n * hrs * 3)
    elif "week" in timeframe_str.lower():
        start = now - timedelta(weeks=n * 3)
    else:
        start = now - timedelta(days=n * 3)

    sym = normalize_symbol(symbol)
    req = CryptoBarsRequest(symbol_or_symbols=sym, timeframe=tf, start=start, limit=n)
    bars = client.get_crypto_bars(req)
    try:
        bar_list = bars[sym]
    except (KeyError, IndexError):
        bar_list = []

    return [
        {
            "open": float(b.open),
            "high": float(b.high),
            "low": float(b.low),
            "close": float(b.close),
            "volume": float(b.volume),
            "timestamp": str(b.timestamp),
        }
        for b in bar_list[-n:]
    ]


def fetch_latest_price(client: CryptoHistoricalDataClient, symbol: str) -> float:
    sym = normalize_symbol(symbol)
    req = CryptoLatestQuoteRequest(symbol_or_symbols=sym)
    quotes = client.get_crypto_latest_quote(req)
    q = quotes[sym]
    return (float(q.ask_price) + float(q.bid_price)) / 2


def fetch_fear_greed() -> int | None:
    """Fetch the current Fear & Greed Index value. Returns int 0-100 or None on error."""
    cache_key = "fear_greed"
    cache_seconds = CONFIG.get("feeds", {}).get("fear_greed", {}).get("cache_seconds", 3600)

    if cache_key in _feed_cache:
        ts, val = _feed_cache[cache_key]
        if time.time() - ts < cache_seconds:
            return val

    url = CONFIG.get("feeds", {}).get("fear_greed", {}).get("url", "https://api.alternative.me/fng/")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "watchtower/1.0"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read())
            val = int(data["data"][0]["value"])
            _feed_cache[cache_key] = (time.time(), val)
            return val
    except Exception as e:
        log.warning("Fear & Greed fetch failed: %s", e)
        # Return cached value if available, even if stale
        if cache_key in _feed_cache:
            return _feed_cache[cache_key][1]
        return None


# ---------------------------------------------------------------------------
# Watch registration (watches.json)
# ---------------------------------------------------------------------------
WATCHES_FILE = Path(__file__).resolve().parent / "watches.json"


def load_watches() -> list[dict]:
    """Load registered watches from watches.json. Returns enabled watches only."""
    if not WATCHES_FILE.exists():
        return []
    try:
        with open(WATCHES_FILE) as f:
            watches = json.load(f)
        return [w for w in watches if w.get("enabled", True)]
    except (json.JSONDecodeError, OSError) as e:
        log.error("Failed to load watches.json: %s", e)
        return []


# ---------------------------------------------------------------------------
# Strategy parsing (used by strategy_tool for registration)
# ---------------------------------------------------------------------------
def parse_strategy_files(strategies_dir: str) -> list[dict]:
    """Read all strategy markdown files and extract signal filters + metadata.
    NOTE: Used by strategy_tool for parsing. Watchtower reads watches.json directly.
    """
    strategies = []
    sdir = Path(strategies_dir)
    if not sdir.exists():
        log.error("Strategies dir not found: %s", strategies_dir)
        return strategies

    for md_file in sorted(sdir.glob("*.md")):
        if md_file.name.startswith("_") or md_file.name == "INDEX.md":
            continue
        try:
            strategy = parse_single_strategy(md_file)
            if strategy:
                strategies.append(strategy)
        except Exception as e:
            log.warning("Failed to parse %s: %s", md_file.name, e)

    return strategies


def parse_single_strategy(path: Path) -> dict | None:
    """Extract frontmatter-style metadata, card, and YAML blocks from a strategy file."""
    text = path.read_text()

    # Extract status from the blockquote header
    status_match = re.search(r"\*\*Status:\*\*\s*(\w+)", text)
    status = status_match.group(1).lower() if status_match else "unknown"

    # Only watch draft and active strategies
    if status not in ("draft", "active"):
        return None

    ticker_match = re.search(r"\*\*Ticker\(s\):\*\*\s*(.+)", text)
    tickers = ticker_match.group(1).strip() if ticker_match else ""

    # Extract Card section (first paragraph after ## Card)
    card_match = re.search(r"## Card\n\n(.+?)(?:\n---|\n##)", text, re.DOTALL)
    card = card_match.group(1).strip() if card_match else ""

    # Extract all YAML blocks
    yaml_blocks = re.findall(r"```yaml\n(.+?)```", text, re.DOTALL)

    signal_filters = None
    risk_rules = None
    execution_params = None
    exit_params = None

    for block in yaml_blocks:
        try:
            parsed = yaml.safe_load(block)
            if not isinstance(parsed, dict):
                continue
            if "entry_conditions" in parsed:
                signal_filters = parsed
            elif "stop_loss_pct" in parsed:
                risk_rules = parsed
            elif "order_type" in parsed:
                execution_params = parsed
            elif "take_profit_levels" in parsed:
                exit_params = parsed
        except yaml.YAMLError:
            continue

    if not signal_filters:
        log.debug("Skipping %s — no signal filters found", path.name)
        return None

    return {
        "name": path.stem,
        "file": str(path),
        "status": status,
        "tickers": tickers,
        "card": card,
        "signal_filters": signal_filters,
        "risk_rules": risk_rules,
        "execution_params": execution_params,
        "exit_params": exit_params,
    }


# ---------------------------------------------------------------------------
# Condition evaluation
# ---------------------------------------------------------------------------
def evaluate_watch(watch: dict, alpaca: CryptoHistoricalDataClient) -> dict | None:
    """Evaluate all entry conditions for a registered watch.

    Returns a signal dict with per-condition results. all_met=True if every condition passed.
    """
    ticker = watch.get("ticker", "")
    conditions = watch.get("conditions", [])

    if not ticker:
        # Fallback: try signal_filters for strategy_tool's parse format
        filters = watch.get("signal_filters", {})
        ticker = filters.get("ticker", watch.get("tickers", "").split(",")[0].strip())
        conditions = conditions or filters.get("entry_conditions", [])

    if not conditions:
        return None

    results = []
    all_met = True

    for cond in conditions:
        indicator = cond.get("indicator", "").upper()
        operator = cond.get("operator", "")
        target = cond.get("value")
        timeframe = cond.get("timeframe", "1d")

        try:
            actual, met, label = evaluate_condition(
                alpaca, ticker, indicator, operator, target, timeframe
            )
            results.append({
                "indicator": indicator,
                "timeframe": timeframe,
                "operator": operator,
                "target": target,
                "actual": actual,
                "met": met,
                "label": label,
            })
            if not met:
                all_met = False
        except Exception as e:
            log.warning("Condition eval failed (%s %s): %s", indicator, ticker, e)
            results.append({
                "indicator": indicator,
                "timeframe": timeframe,
                "operator": operator,
                "target": target,
                "actual": None,
                "met": False,
                "label": f"ERROR: {e}",
            })
            all_met = False

    return {
        "strategy": watch.get("name", watch.get("strategy", "unknown")),
        "ticker": ticker,
        "all_met": all_met,
        "conditions": results,
        "card": watch.get("card", ""),
        "risk_rules": watch.get("risk_rules"),
        "execution_params": watch.get("execution_params"),
    }


def evaluate_condition(
    alpaca: CryptoHistoricalDataClient,
    ticker: str,
    indicator: str,
    operator: str,
    target: Any,
    timeframe: str,
) -> tuple[float | None, bool, str]:
    """Evaluate a single condition. Returns (actual_value, is_met, human_label)."""

    if indicator == "PRICE" and isinstance(target, str) and target.startswith("EMA_"):
        # Price vs EMA comparison
        ema_period = int(target.split("_")[1])
        tf_key = normalize_timeframe(timeframe)
        bars = fetch_bars(alpaca, ticker, tf_key, max(ema_period + 10, 60))
        closes = [b["close"] for b in bars]
        price = closes[-1] if closes else None
        ema_val = latest_ema(closes, ema_period)

        if price is None or ema_val is None:
            return None, False, f"Insufficient data for EMA({ema_period})"

        met = compare(price, operator, ema_val)
        pct = ((price - ema_val) / ema_val) * 100
        return price, met, f"Price ${price:,.2f} {'>' if met else '<'} EMA({ema_period}) ${ema_val:,.2f} ({pct:+.1f}%)"

    elif indicator.startswith("RSI_"):
        period = int(indicator.split("_")[1])
        tf_key = normalize_timeframe(timeframe)
        bars = fetch_bars(alpaca, ticker, tf_key, max(period + 10, 30))
        closes = [b["close"] for b in bars]
        rsi_val = latest_rsi(closes, period)

        if rsi_val is None:
            return None, False, f"Insufficient data for RSI({period})"

        met = compare(rsi_val, operator, float(target))
        return rsi_val, met, f"RSI({period}) {rsi_val:.1f} {operator} {target}"

    elif indicator == "FEAR_GREED_INDEX":
        val = fetch_fear_greed()
        if val is None:
            return None, False, "Fear & Greed Index unavailable"
        met = compare(float(val), operator, float(target))
        return float(val), met, f"Fear & Greed {val} {operator} {target}"

    else:
        return None, False, f"Unknown indicator: {indicator}"


def normalize_timeframe(tf: str) -> str:
    """Normalize strategy timeframe strings to keys our fetch_bars understands."""
    mapping = {
        "1d": "1day", "1day": "1day", "daily": "1day",
        "4h": "4h", "1h": "1h", "15min": "15min", "5min": "5min", "1min": "1min",
        "1w": "1week", "1week": "1week",
    }
    return mapping.get(tf.lower(), tf.lower())


def compare(actual: float, op: str, target: float) -> bool:
    ops = {
        ">": lambda a, b: a > b,
        ">=": lambda a, b: a >= b,
        "<": lambda a, b: a < b,
        "<=": lambda a, b: a <= b,
        "==": lambda a, b: abs(a - b) < 1e-9,
    }
    fn = ops.get(op)
    if fn is None:
        raise ValueError(f"Unknown operator: {op}")
    return fn(actual, target)


# ---------------------------------------------------------------------------
# Alert dispatch
# ---------------------------------------------------------------------------
def send_alert(signal: dict) -> bool:
    """POST an alert to the OpenClaw hooks API."""
    oc = CONFIG.get("openclaw", {})
    url = oc.get("hooks_url", "http://127.0.0.1:18789/hooks/agent")
    token = os.environ.get(oc.get("hooks_token_env", "OPENCLAW_HOOKS_TOKEN"), "")

    if not token:
        log.error("No hooks token available — cannot send alert")
        return False

    # Build the alert message for Han
    lines = [
        f"**WATCHTOWER ALERT** — Strategy: `{signal['strategy']}`",
        f"Ticker: **{signal['ticker']}**",
        "",
        "**Signal Conditions (ALL MET):**",
    ]
    for c in signal["conditions"]:
        check = "PASS" if c["met"] else "FAIL"
        lines.append(f"  [{check}] {c['label']}")

    lines.append("")
    lines.append(f"**Strategy Card:** {signal['card']}")

    if signal.get("execution_params"):
        ep = signal["execution_params"]
        lines.append(f"\n**Execution:** {ep.get('order_type', 'market')} / "
                     f"position {ep.get('position_pct', '?')}% / "
                     f"scale {ep.get('scale_levels', 1)} levels")

    if signal.get("risk_rules"):
        rr = signal["risk_rules"]
        lines.append(f"**Risk:** stop {rr.get('stop_loss_pct', '?')}% / "
                     f"trailing {rr.get('trailing_stop_pct', '?')}% / "
                     f"max position {rr.get('max_position_pct', '?')}%")

    lines.append("")
    lines.append("Evaluate this setup. Check news and macro context. "
                 "Is the fear source noise or a genuine threat? Go/no-go?")

    message = "\n".join(lines)

    payload = {
        "message": message,
        "name": f"Watchtower-{signal['strategy']}",
        "sessionKey": f"hook:watchtower:{signal['strategy']}",
        "deliver": oc.get("deliver", True),
        "channel": oc.get("channel", "discord"),
        "model": oc.get("model", "openrouter/google/gemini-2.5-flash"),
        "timeoutSeconds": oc.get("timeout_seconds", 90),
    }

    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            log.info("Alert sent for %s — HTTP %s", signal["strategy"], resp.status)
            return True
    except urllib.error.HTTPError as e:
        log.error("Alert HTTP error: %s %s", e.code, e.read().decode()[:200])
        return False
    except Exception as e:
        log.error("Alert failed: %s", e)
        return False


def send_status_report(results: list[dict]) -> None:
    """Optionally send a periodic status summary (not an alert) via /hooks/wake."""
    # Only log locally for now — can be upgraded to post to hooks/wake later
    for r in results:
        met_count = sum(1 for c in r["conditions"] if c["met"])
        total = len(r["conditions"])
        log.info("Strategy %s: %d/%d conditions met for %s",
                 r["strategy"], met_count, total, r["ticker"])


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def setup_logging():
    log_cfg = CONFIG.get("logging", {})
    level = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)

    log.setLevel(level)
    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    # Console
    ch = logging.StreamHandler()
    ch.setFormatter(formatter)
    log.addHandler(ch)

    # File (rotating)
    log_file = log_cfg.get("file")
    if log_file:
        fh = RotatingFileHandler(
            log_file,
            maxBytes=log_cfg.get("max_bytes", 5 * 1024 * 1024),
            backupCount=log_cfg.get("backup_count", 3),
        )
        fh.setFormatter(formatter)
        log.addHandler(fh)


def run_check(alpaca: CryptoHistoricalDataClient) -> None:
    """Run one evaluation cycle across all registered watches."""
    watches = load_watches()

    if not watches:
        log.info("No registered watches found.")
        return

    log.info("Evaluating %d watches...", len(watches))
    results = []

    for watch in watches:
        name = watch.get("name", "unknown")
        try:
            signal = evaluate_watch(watch, alpaca)
            if signal:
                results.append(signal)
                if signal["all_met"]:
                    log.info("ALL CONDITIONS MET for %s — sending alert!", name)
                    send_alert(signal)
                else:
                    met = sum(1 for c in signal["conditions"] if c["met"])
                    total = len(signal["conditions"])
                    log.info("Watch %s: %d/%d conditions met", name, met, total)
        except Exception as e:
            log.error("Error evaluating %s: %s", name, e)

    if results:
        send_status_report(results)


def main():
    global CONFIG, RUNNING

    # Load config
    CONFIG = load_config()
    setup_logging()

    log.info("Watchtower starting up")
    log.info("Polling interval: %ds", CONFIG.get("polling", {}).get("interval_seconds", 900))

    # Register signal handlers
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGHUP, handle_reload)

    load_env()

    # Init Alpaca client
    try:
        alpaca = get_alpaca_data_client()
        log.info("Alpaca data client initialized")
    except Exception as e:
        log.critical("Failed to init Alpaca client: %s", e)
        sys.exit(1)

    interval = CONFIG.get("polling", {}).get("interval_seconds", 900)

    # Startup check
    if CONFIG.get("polling", {}).get("startup_check", True):
        log.info("Running startup check...")
        try:
            run_check(alpaca)
        except Exception as e:
            log.error("Startup check failed: %s", e)

    # Main loop
    while RUNNING:
        try:
            time.sleep(interval)
            if not RUNNING:
                break
            run_check(alpaca)
        except Exception as e:
            log.error("Check cycle error: %s", e)
            # Don't crash on transient errors, just log and continue

    log.info("Watchtower stopped.")


if __name__ == "__main__":
    main()
