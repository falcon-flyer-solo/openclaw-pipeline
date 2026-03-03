#!/usr/bin/env python3
"""Strategy tool — CLI for managing watchtower watches.

Han uses this to register, validate, and check strategy conditions.
The watchtower monitors only explicitly registered watches.

Usage:
    python3 strategy_tool.py <command> [args...]

Commands:
    register <strategy.md>     Parse strategy, register conditions in watches.json
    unregister <name>          Remove a watch
    list                       Show all registered watches
    check <name>               One-off evaluation against live data
    enable <name>              Enable a disabled watch
    disable <name>             Disable without removing
    validate <strategy.md>     Check file parses correctly without registering
    indicators                 List supported indicators, operators, timeframes
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

# Pipeline-local imports
PIPELINE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PIPELINE_DIR))

import yaml
from watchtower import (
    parse_single_strategy,
    evaluate_condition,
    normalize_timeframe,
    get_alpaca_data_client,
    fetch_fear_greed,
    load_config,
    load_env,
    CONFIG,
)
import watchtower as wt

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
WATCHES_FILE = PIPELINE_DIR / "watches.json"
STRATEGIES_DIR = Path.home() / ".openclaw" / "workspace" / "strategies"

# ---------------------------------------------------------------------------
# Supported indicators (must match watchtower's evaluate_condition)
# ---------------------------------------------------------------------------
SUPPORTED_INDICATORS = {
    "PRICE": "Price vs EMA (e.g., PRICE > EMA_50). Requires timeframe.",
    "RSI_N": "Relative Strength Index, any period (e.g., RSI_14 < 30). Requires timeframe.",
    "FEAR_GREED_INDEX": "Crypto Fear & Greed Index, 0-100. No timeframe needed.",
}

SUPPORTED_OPERATORS = [">", ">=", "<", "<=", "=="]

SUPPORTED_TIMEFRAMES = {
    "1min": "1 minute bars",
    "5min": "5 minute bars",
    "15min": "15 minute bars",
    "1h": "1 hour bars",
    "4h": "4 hour bars",
    "1d": "Daily bars",
    "1week": "Weekly bars",
}


# ---------------------------------------------------------------------------
# Watches file management
# ---------------------------------------------------------------------------
def load_watches() -> list[dict]:
    if not WATCHES_FILE.exists():
        return []
    with open(WATCHES_FILE) as f:
        return json.load(f)


def save_watches(watches: list[dict]) -> None:
    with open(WATCHES_FILE, "w") as f:
        json.dump(watches, f, indent=2)
        f.write("\n")


def find_watch(watches: list[dict], name: str) -> dict | None:
    for w in watches:
        if w["name"] == name:
            return w
    return None


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------
def validate_condition(cond: dict) -> list[str]:
    """Validate a single entry condition. Returns list of errors (empty = OK)."""
    errors = []
    indicator = cond.get("indicator", "")
    operator = cond.get("operator", "")
    value = cond.get("value")
    timeframe = cond.get("timeframe")

    # Check indicator
    if indicator == "PRICE":
        if not isinstance(value, str) or not value.startswith("EMA_"):
            errors.append(f"PRICE indicator requires EMA_N value (got: {value})")
        else:
            try:
                period = int(value.split("_")[1])
                if period < 2:
                    errors.append(f"EMA period must be >= 2 (got: {period})")
            except (IndexError, ValueError):
                errors.append(f"Invalid EMA period in: {value}")
        if not timeframe:
            errors.append("PRICE indicator requires a timeframe")
    elif indicator.startswith("RSI_"):
        try:
            period = int(indicator.split("_")[1])
            if period < 2:
                errors.append(f"RSI period must be >= 2 (got: {period})")
        except (IndexError, ValueError):
            errors.append(f"Invalid RSI indicator format: {indicator}")
        if not timeframe:
            errors.append(f"{indicator} requires a timeframe")
    elif indicator == "FEAR_GREED_INDEX":
        pass  # No timeframe needed
    else:
        errors.append(f"Unsupported indicator: {indicator}")

    # Check operator
    if operator not in SUPPORTED_OPERATORS:
        errors.append(f"Unsupported operator: {operator} (use: {', '.join(SUPPORTED_OPERATORS)})")

    # Check timeframe if provided
    if timeframe and timeframe.lower() not in SUPPORTED_TIMEFRAMES:
        errors.append(f"Unsupported timeframe: {timeframe} (use: {', '.join(SUPPORTED_TIMEFRAMES)})")

    return errors


def validate_strategy(path: Path) -> tuple[dict | None, list[str]]:
    """Parse and validate a strategy file. Returns (parsed_strategy, errors)."""
    errors = []

    if not path.exists():
        return None, [f"File not found: {path}"]

    try:
        strategy = parse_single_strategy(path)
    except Exception as e:
        return None, [f"Parse error: {e}"]

    if strategy is None:
        return None, ["No signal filters found, or status is not draft/active"]

    filters = strategy.get("signal_filters", {})
    conditions = filters.get("entry_conditions", [])

    if not conditions:
        errors.append("No entry_conditions defined in Signal Filters YAML block")
        return strategy, errors

    if not filters.get("ticker") and not strategy.get("tickers"):
        errors.append("No ticker defined (need ticker in Signal Filters or Ticker(s) in metadata)")

    for i, cond in enumerate(conditions):
        cond_errors = validate_condition(cond)
        for err in cond_errors:
            errors.append(f"Condition {i + 1}: {err}")

    return strategy, errors


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def cmd_validate(args: list[str]) -> int:
    if not args:
        print("Usage: strategy_tool.py validate <strategy.md>")
        return 1

    path = resolve_strategy_path(args[0])
    strategy, errors = validate_strategy(path)

    if errors:
        print(f"VALIDATION FAILED — {path.name}")
        for err in errors:
            print(f"  ERROR: {err}")
        return 1

    filters = strategy["signal_filters"]
    conditions = filters.get("entry_conditions", [])
    ticker = filters.get("ticker", strategy.get("tickers", "?"))
    print(f"VALID — {path.name}")
    print(f"  Strategy: {strategy['name']}")
    print(f"  Status: {strategy['status']}")
    print(f"  Ticker: {ticker}")
    print(f"  Conditions: {len(conditions)}")
    for i, c in enumerate(conditions):
        tf = f" ({c.get('timeframe', '')})" if c.get("timeframe") else ""
        print(f"    {i + 1}. {c['indicator']} {c['operator']} {c['value']}{tf}")
    return 0


def cmd_register(args: list[str]) -> int:
    if not args:
        print("Usage: strategy_tool.py register <strategy.md>")
        return 1

    path = resolve_strategy_path(args[0])
    strategy, errors = validate_strategy(path)

    if errors:
        print(f"Cannot register — validation failed for {path.name}:")
        for err in errors:
            print(f"  ERROR: {err}")
        return 1

    filters = strategy["signal_filters"]
    conditions = filters.get("entry_conditions", [])
    ticker = filters.get("ticker", strategy.get("tickers", "").split(",")[0].strip())
    name = strategy["name"]

    watches = load_watches()

    # enabled = true only for "active" strategies; draft strategies register
    # but stay disabled until explicitly activated
    status = strategy.get("status", "draft")
    enabled = status == "active"

    # Check if already registered
    existing = find_watch(watches, name)
    if existing:
        # Update in place
        existing["ticker"] = ticker
        existing["conditions"] = conditions
        existing["card"] = strategy.get("card", "")
        existing["execution_params"] = strategy.get("execution_params")
        existing["risk_rules"] = strategy.get("risk_rules")
        existing["exit_params"] = strategy.get("exit_params")
        existing["enabled"] = enabled
        existing["registered_at"] = datetime.now(timezone.utc).isoformat()
        action = "Updated"
    else:
        watch = {
            "name": name,
            "strategy_file": path.name,
            "ticker": ticker,
            "conditions": conditions,
            "card": strategy.get("card", ""),
            "execution_params": strategy.get("execution_params"),
            "risk_rules": strategy.get("risk_rules"),
            "exit_params": strategy.get("exit_params"),
            "enabled": enabled,
            "registered_at": datetime.now(timezone.utc).isoformat(),
        }
        watches.append(watch)
        action = "Registered"

    save_watches(watches)

    enabled_str = "enabled" if enabled else "disabled (status: %s)" % status
    print(f"{action} '{name}' — {len(conditions)} conditions for {ticker} [{enabled_str}]")
    for i, c in enumerate(conditions):
        tf = f" ({c.get('timeframe', '')})" if c.get("timeframe") else ""
        print(f"  {i + 1}. {c['indicator']} {c['operator']} {c['value']}{tf}")
    if enabled:
        print(f"\nWatchtower will pick this up on its next cycle (≤15 min).")
    else:
        print(f"\nRegistered but not active. Set status to 'active' in the .md file and re-register to enable.")
    return 0


def cmd_unregister(args: list[str]) -> int:
    if not args:
        print("Usage: strategy_tool.py unregister <name>")
        return 1

    name = args[0]
    watches = load_watches()
    original_len = len(watches)
    watches = [w for w in watches if w["name"] != name]

    if len(watches) == original_len:
        print(f"No watch found with name: {name}")
        return 1

    save_watches(watches)
    print(f"Unregistered '{name}'.")
    return 0


def cmd_list(args: list[str]) -> int:
    watches = load_watches()
    if not watches:
        print("No registered watches.")
        return 0

    print(f"{'Name':<30} {'Ticker':<10} {'Conds':>5} {'Enabled':>8}")
    print("-" * 57)
    for w in watches:
        enabled = "yes" if w.get("enabled", True) else "no"
        print(f"{w['name']:<30} {w['ticker']:<10} {len(w['conditions']):>5} {enabled:>8}")
    return 0


def cmd_enable(args: list[str]) -> int:
    return _set_enabled(args, True)


def cmd_disable(args: list[str]) -> int:
    return _set_enabled(args, False)


def _set_enabled(args: list[str], enabled: bool) -> int:
    if not args:
        action = "enable" if enabled else "disable"
        print(f"Usage: strategy_tool.py {action} <name>")
        return 1

    name = args[0]
    watches = load_watches()
    watch = find_watch(watches, name)
    if not watch:
        print(f"No watch found with name: {name}")
        return 1

    watch["enabled"] = enabled
    save_watches(watches)
    state = "enabled" if enabled else "disabled"
    print(f"Watch '{name}' {state}.")
    strategy_file = watch.get("strategy_file", "")
    if strategy_file:
        new_status = "active" if enabled else "paused"
        print(f"  Reminder: update Status in strategies/{strategy_file} to '{new_status}' and update INDEX.md")
    return 0


def cmd_check(args: list[str]) -> int:
    """Run a one-off evaluation of a registered watch against live data."""
    if not args:
        print("Usage: strategy_tool.py check <name>")
        return 1

    name = args[0]
    watches = load_watches()
    watch = find_watch(watches, name)
    if not watch:
        print(f"No watch found with name: {name}")
        return 1

    # Init environment and clients
    init_env()
    alpaca = get_alpaca_data_client()

    ticker = watch["ticker"]
    conditions = watch["conditions"]

    print(f"Checking '{name}' — {ticker}")
    print(f"{'':2}{'Condition':<40} {'Result':>8}  {'Detail'}")
    print("-" * 80)

    met_count = 0
    total = len(conditions)

    for cond in conditions:
        indicator = cond.get("indicator", "").upper()
        operator = cond.get("operator", "")
        target = cond.get("value")
        timeframe = cond.get("timeframe", "1d")

        try:
            actual, met, label = evaluate_condition(
                alpaca, ticker, indicator, operator, target, timeframe
            )
            status = "PASS" if met else "FAIL"
            if met:
                met_count += 1
            tf_str = f" ({timeframe})" if timeframe else ""
            cond_str = f"{indicator} {operator} {target}{tf_str}"
            print(f"  {cond_str:<40} [{status:>4}]  {label}")
        except Exception as e:
            tf_str = f" ({timeframe})" if timeframe else ""
            cond_str = f"{indicator} {operator} {target}{tf_str}"
            print(f"  {cond_str:<40} [ ERR]  {e}")

    print()
    all_met = met_count == total
    if all_met:
        print(f"ALL {total} CONDITIONS MET — watchtower would fire an alert.")
    else:
        print(f"{met_count}/{total} conditions met — no alert.")
    return 0


def cmd_indicators(args: list[str]) -> int:
    print("Supported Indicators")
    print("=" * 60)
    for name, desc in SUPPORTED_INDICATORS.items():
        print(f"  {name:<25} {desc}")

    print(f"\nOperators: {', '.join(SUPPORTED_OPERATORS)}")

    print(f"\nTimeframes:")
    for tf, desc in SUPPORTED_TIMEFRAMES.items():
        print(f"  {tf:<10} {desc}")

    print("\nExamples:")
    print("  PRICE > EMA_50       (timeframe: 1d)   — Price above 50-day EMA")
    print("  RSI_14 < 30          (timeframe: 4h)    — RSI oversold on 4h")
    print("  FEAR_GREED_INDEX < 40                   — Retail fear elevated")
    return 0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def resolve_strategy_path(arg: str) -> Path:
    """Resolve a strategy file path — accept filename, relative, or absolute."""
    p = Path(arg)
    if p.exists():
        return p.resolve()
    # Try in strategies dir
    candidate = STRATEGIES_DIR / arg
    if candidate.exists():
        return candidate.resolve()
    # Try adding .md
    candidate = STRATEGIES_DIR / f"{arg}.md"
    if candidate.exists():
        return candidate.resolve()
    # Return as-is, let caller handle missing file
    return p.resolve()


def init_env():
    """Load .env and watchtower config."""
    load_env()
    wt.CONFIG = load_config()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
COMMANDS = {
    "register": cmd_register,
    "unregister": cmd_unregister,
    "list": cmd_list,
    "check": cmd_check,
    "enable": cmd_enable,
    "disable": cmd_disable,
    "validate": cmd_validate,
    "indicators": cmd_indicators,
}


def main():
    if len(sys.argv) < 2 or sys.argv[1] in ("-h", "--help", "help"):
        print(__doc__)
        sys.exit(0)

    cmd = sys.argv[1]
    args = sys.argv[2:]

    if cmd not in COMMANDS:
        print(f"Unknown command: {cmd}")
        print(f"Available: {', '.join(COMMANDS.keys())}")
        sys.exit(1)

    sys.exit(COMMANDS[cmd](args))


if __name__ == "__main__":
    main()
