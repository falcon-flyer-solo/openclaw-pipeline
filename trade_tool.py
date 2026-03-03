#!/usr/bin/env python3
"""Trade tool — CLI for tracking trades with semantic explanations.

Han uses this to log trades, add notes, and generate performance reports.
The self-improvement loop depends on honest thesis/reason annotations.

Usage:
    python3 trade_tool.py <command> [args...]

Commands:
    open <symbol> <side> <price> <qty> [opts]  Log a new trade
    close <id> <exit_price> [opts]             Close a trade with exit reason
    note <id> <content...>                     Add a note to an open trade
    list [--status S] [--strategy S] [--limit N]  List trades
    show <id>                                  Full detail + notes for one trade
    report [--days N] [--strategy S]           Performance report for review
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

from alpaca.trading.client import TradingClient
from alpaca.trading.requests import MarketOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce

PIPELINE_DIR = Path(__file__).resolve().parent
OPENCLAW_DIR = Path.home() / ".openclaw"
ENV_FILE = OPENCLAW_DIR / ".env"
DB_PATH = PIPELINE_DIR / "trades.db"


# ---------------------------------------------------------------------------
# Environment & Alpaca
# ---------------------------------------------------------------------------
def load_env():
    """Load .env file into os.environ."""
    if not ENV_FILE.exists():
        return
    for line in ENV_FILE.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, _, val = line.partition("=")
            os.environ.setdefault(key.strip(), val.strip())


def get_trading_client() -> TradingClient:
    load_env()
    key = os.environ.get("ALPACA_API_KEY")
    secret = os.environ.get("ALPACA_API_SECRET")
    if not key or not secret:
        print("Error: ALPACA_API_KEY and ALPACA_API_SECRET must be set")
        sys.exit(1)
    return TradingClient(key, secret, paper=True)


def submit_and_wait(client: TradingClient, req: MarketOrderRequest, timeout: int = 15):
    """Submit order and poll until filled or timeout."""
    order = client.submit_order(req)
    deadline = time.time() + timeout
    while order.status.value not in ("filled", "cancelled", "expired", "rejected"):
        if time.time() > deadline:
            break
        time.sleep(0.5)
        order = client.get_order_by_id(order.id)
    return order


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def get_db() -> sqlite3.Connection:
    """Open DB connection and ensure schema exists."""
    db = sqlite3.connect(str(DB_PATH))
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            strategy TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL CHECK(side IN ('buy', 'sell', 'short', 'cover')),
            entry_price REAL NOT NULL,
            entry_qty REAL NOT NULL,
            entry_time TEXT NOT NULL,
            exit_price REAL,
            exit_qty REAL,
            exit_time TEXT,
            pnl_dollars REAL,
            pnl_pct REAL,
            status TEXT NOT NULL DEFAULT 'open' CHECK(status IN ('open', 'closed', 'cancelled')),
            signal_source TEXT,
            entry_thesis TEXT,
            exit_reason TEXT,
            tags TEXT,
            order_id TEXT,
            exit_order_id TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS trade_notes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_id INTEGER NOT NULL REFERENCES trades(id),
            timestamp TEXT NOT NULL DEFAULT (datetime('now')),
            content TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_trades_status ON trades(status);
        CREATE INDEX IF NOT EXISTS idx_trades_strategy ON trades(strategy);
        CREATE INDEX IF NOT EXISTS idx_trades_entry_time ON trades(entry_time);
    """)
    # Migrate: add order_id columns if missing (existing DBs)
    cols = {row[1] for row in db.execute("PRAGMA table_info(trades)").fetchall()}
    if "order_id" not in cols:
        db.execute("ALTER TABLE trades ADD COLUMN order_id TEXT")
    if "exit_order_id" not in cols:
        db.execute("ALTER TABLE trades ADD COLUMN exit_order_id TEXT")
    return db


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def cmd_open(args: list[str]) -> int:
    """Place an order on Alpaca, then log the trade on fill."""
    parser = argparse.ArgumentParser(prog="trade_tool.py open", description="Place order & log trade")
    parser.add_argument("symbol", help="Ticker (e.g., BTC/USD)")
    parser.add_argument("side", choices=["buy", "sell", "short", "cover"], help="Trade side")
    parser.add_argument("amount", help="Qty (number) or notional ($amount, e.g. $500)")
    parser.add_argument("--strategy", required=True, help="Strategy name")
    parser.add_argument("--thesis", required=True, help="Entry reasoning (why are you entering?)")
    parser.add_argument("--signal", choices=["watchtower", "newswire", "manual", "cron"], default="manual",
                        help="Signal source")
    parser.add_argument("--tags", type=str, default="", help="Comma-separated tags")

    try:
        parsed = parser.parse_args(args)
    except SystemExit:
        return 1

    # Determine order side
    if parsed.side in ("buy", "cover"):
        order_side = OrderSide.BUY
    else:
        order_side = OrderSide.SELL

    # Parse qty vs notional
    amount = str(parsed.amount)
    params: dict = dict(symbol=parsed.symbol, side=order_side, time_in_force=TimeInForce.GTC)
    if amount.startswith("$"):
        params["notional"] = float(amount[1:].replace(",", ""))
    else:
        params["qty"] = float(amount)

    # Submit order to Alpaca
    client = get_trading_client()
    req = MarketOrderRequest(**params)
    print(f"Submitting {parsed.side.upper()} order for {parsed.symbol}...")

    try:
        order = submit_and_wait(client, req)
    except Exception as e:
        print(f"ORDER FAILED — Alpaca rejected the order: {e}")
        print("Trade NOT logged.")
        return 1

    if order.status.value != "filled":
        print(f"ORDER NOT FILLED — status: {order.status.value}")
        print(f"Order ID: {order.id}")
        print("Trade NOT logged. Check order status manually.")
        return 1

    # Order filled — log to database with actual fill data
    fill_price = float(order.filled_avg_price)
    fill_qty = float(order.filled_qty)
    now = datetime.now(timezone.utc).isoformat()

    db = get_db()
    cursor = db.execute(
        """INSERT INTO trades (strategy, symbol, side, entry_price, entry_qty, entry_time,
                               status, signal_source, entry_thesis, tags, order_id,
                               created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?)""",
        (parsed.strategy, parsed.symbol, parsed.side, fill_price, fill_qty,
         now, parsed.signal, parsed.thesis, parsed.tags or None, str(order.id), now, now),
    )
    db.commit()
    trade_id = cursor.lastrowid

    print(f"TRADE OPENED — #{trade_id}")
    print(f"  Symbol: {parsed.symbol} | Side: {parsed.side}")
    print(f"  Fill Price: ${fill_price:,.2f} | Fill Qty: {fill_qty}")
    print(f"  Order ID: {order.id}")
    print(f"  Strategy: {parsed.strategy}")
    print(f"  Signal: {parsed.signal}")
    print(f"  Thesis: {parsed.thesis}")
    if parsed.tags:
        print(f"  Tags: {parsed.tags}")
    db.close()
    return 0


def cmd_close(args: list[str]) -> int:
    """Place exit order on Alpaca, then update the trade record."""
    parser = argparse.ArgumentParser(prog="trade_tool.py close", description="Close a trade")
    parser.add_argument("id", type=int, help="Trade ID")
    parser.add_argument("--reason", required=True, help="Exit reasoning (why are you exiting?)")
    parser.add_argument("--qty", type=float, default=None, help="Partial close qty (defaults to full)")

    try:
        parsed = parser.parse_args(args)
    except SystemExit:
        return 1

    db = get_db()
    trade = db.execute("SELECT * FROM trades WHERE id = ?", (parsed.id,)).fetchone()

    if not trade:
        print(f"No trade found with ID: {parsed.id}")
        db.close()
        return 1

    if trade["status"] != "open":
        print(f"Trade #{parsed.id} is already {trade['status']}.")
        db.close()
        return 1

    exit_qty = parsed.qty if parsed.qty is not None else trade["entry_qty"]
    entry_price = trade["entry_price"]
    side = trade["side"]

    # Determine exit order side (opposite of entry)
    if side in ("buy", "cover"):
        order_side = OrderSide.SELL
    else:
        order_side = OrderSide.BUY

    # Submit exit order to Alpaca — use actual position qty for full close
    client = get_trading_client()
    if parsed.qty is None:
        # Alpaca stores positions without slash (BTCUSD not BTC/USD)
        pos_symbol = trade["symbol"].replace("/", "")
        try:
            pos = client.get_open_position(pos_symbol)
            exit_qty = float(pos.qty)
        except Exception:
            pass  # fall back to DB qty
    req = MarketOrderRequest(
        symbol=trade["symbol"], side=order_side,
        qty=exit_qty, time_in_force=TimeInForce.GTC,
    )
    print(f"Submitting exit order for trade #{parsed.id} ({trade['symbol']})...")

    try:
        order = submit_and_wait(client, req)
    except Exception as e:
        print(f"EXIT ORDER FAILED — Alpaca rejected the order: {e}")
        print("Trade NOT closed.")
        db.close()
        return 1

    if order.status.value != "filled":
        print(f"EXIT ORDER NOT FILLED — status: {order.status.value}")
        print(f"Order ID: {order.id}")
        print("Trade NOT closed. Check order status manually.")
        db.close()
        return 1

    # Order filled — calculate P&L from actual fill
    exit_price = float(order.filled_avg_price)
    filled_qty = float(order.filled_qty)

    if side in ("buy", "cover"):
        pnl_dollars = (exit_price - entry_price) * filled_qty
    else:
        pnl_dollars = (entry_price - exit_price) * filled_qty

    pnl_pct = ((exit_price - entry_price) / entry_price) * 100
    if side in ("sell", "short"):
        pnl_pct = -pnl_pct

    now = datetime.now(timezone.utc).isoformat()
    db.execute(
        """UPDATE trades SET exit_price = ?, exit_qty = ?, exit_time = ?,
                             pnl_dollars = ?, pnl_pct = ?, status = 'closed',
                             exit_reason = ?, exit_order_id = ?, updated_at = ?
           WHERE id = ?""",
        (exit_price, filled_qty, now, pnl_dollars, pnl_pct, parsed.reason,
         str(order.id), now, parsed.id),
    )
    db.commit()

    # Duration
    entry_dt = datetime.fromisoformat(trade["entry_time"])
    exit_dt = datetime.fromisoformat(now)
    duration = exit_dt - entry_dt

    pnl_sign = "+" if pnl_dollars >= 0 else ""
    print(f"TRADE CLOSED — #{parsed.id}")
    print(f"  Symbol: {trade['symbol']} | Side: {side}")
    print(f"  Entry: ${entry_price:,.2f} -> Exit: ${exit_price:,.2f}")
    print(f"  Fill Qty: {filled_qty} | Order ID: {order.id}")
    print(f"  P&L: {pnl_sign}${pnl_dollars:,.2f} ({pnl_sign}{pnl_pct:.1f}%)")
    print(f"  Duration: {duration.days} days")
    print(f"  Reason: {parsed.reason}")
    db.close()
    return 0


def cmd_note(args: list[str]) -> int:
    """Add a mid-trade observation."""
    if len(args) < 2:
        print("Usage: trade_tool.py note <id> <content...>")
        return 1

    try:
        trade_id = int(args[0])
    except ValueError:
        print(f"Invalid trade ID: {args[0]}")
        return 1

    content = " ".join(args[1:])
    db = get_db()
    trade = db.execute("SELECT id, symbol, status FROM trades WHERE id = ?", (trade_id,)).fetchone()

    if not trade:
        print(f"No trade found with ID: {trade_id}")
        db.close()
        return 1

    now = datetime.now(timezone.utc).isoformat()
    db.execute("INSERT INTO trade_notes (trade_id, timestamp, content) VALUES (?, ?, ?)",
               (trade_id, now, content))
    db.commit()

    note_count = db.execute("SELECT COUNT(*) FROM trade_notes WHERE trade_id = ?", (trade_id,)).fetchone()[0]
    print(f"Note added to trade #{trade_id} ({trade['symbol']}) — {note_count} note(s) total.")
    db.close()
    return 0


def cmd_list(args: list[str]) -> int:
    """List trades."""
    parser = argparse.ArgumentParser(prog="trade_tool.py list", description="List trades")
    parser.add_argument("--status", choices=["open", "closed", "cancelled", "all"], default="open",
                        help="Filter by status (default: open)")
    parser.add_argument("--strategy", type=str, default=None, help="Filter by strategy")
    parser.add_argument("--limit", type=int, default=20, help="Max results (default: 20)")

    try:
        parsed = parser.parse_args(args)
    except SystemExit:
        return 1

    db = get_db()
    query = "SELECT * FROM trades"
    params: list = []
    clauses: list[str] = []

    if parsed.status != "all":
        clauses.append("status = ?")
        params.append(parsed.status)
    if parsed.strategy:
        clauses.append("strategy = ?")
        params.append(parsed.strategy)

    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    query += " ORDER BY id DESC LIMIT ?"
    params.append(parsed.limit)

    trades = db.execute(query, params).fetchall()

    if not trades:
        label = parsed.status if parsed.status != "all" else ""
        print(f"No {label} trades found.".strip())
        db.close()
        return 0

    print(f"{'ID':>4}  {'Symbol':<10} {'Side':<6} {'Entry':>12} {'P&L':>12} {'Status':<9} {'Strategy':<25} {'Date':<12}")
    print("-" * 96)

    for t in trades:
        entry_dt = datetime.fromisoformat(t["entry_time"]).strftime("%Y-%m-%d")
        if t["status"] == "closed" and t["pnl_pct"] is not None:
            sign = "+" if t["pnl_pct"] >= 0 else ""
            pnl_str = f"{sign}{t['pnl_pct']:.1f}%"
        else:
            pnl_str = "(open)"

        print(f"{t['id']:>4}  {t['symbol']:<10} {t['side']:<6} ${t['entry_price']:>10,.2f} {pnl_str:>12} "
              f"{t['status']:<9} {t['strategy']:<25} {entry_dt}")

    db.close()
    return 0


def cmd_show(args: list[str]) -> int:
    """Full detail + notes for one trade."""
    if not args:
        print("Usage: trade_tool.py show <id>")
        return 1

    try:
        trade_id = int(args[0])
    except ValueError:
        print(f"Invalid trade ID: {args[0]}")
        return 1

    db = get_db()
    trade = db.execute("SELECT * FROM trades WHERE id = ?", (trade_id,)).fetchone()

    if not trade:
        print(f"No trade found with ID: {trade_id}")
        db.close()
        return 1

    status_label = trade["status"].upper()
    print(f"TRADE #{trade['id']} — {trade['symbol']} ({trade['side']}) — {status_label}")
    print(f"  Strategy: {trade['strategy']}")
    if trade["signal_source"]:
        print(f"  Signal: {trade['signal_source']}")

    entry_dt = datetime.fromisoformat(trade["entry_time"]).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"\n  Entry: ${trade['entry_price']:,.2f} x {trade['entry_qty']} @ {entry_dt}")

    if trade["status"] == "closed":
        exit_dt = datetime.fromisoformat(trade["exit_time"]).strftime("%Y-%m-%dT%H:%M:%SZ")
        sign = "+" if trade["pnl_dollars"] >= 0 else ""
        entry = datetime.fromisoformat(trade["entry_time"])
        exit_ = datetime.fromisoformat(trade["exit_time"])
        duration = (exit_ - entry).days
        print(f"  Exit:  ${trade['exit_price']:,.2f} x {trade['exit_qty']} @ {exit_dt}")
        print(f"  P&L: {sign}${trade['pnl_dollars']:,.2f} ({sign}{trade['pnl_pct']:.1f}%) | Duration: {duration} days")

    if trade["entry_thesis"]:
        print(f"\n  Thesis: {trade['entry_thesis']}")
    if trade["exit_reason"]:
        print(f"  Exit reason: {trade['exit_reason']}")
    if trade["tags"]:
        print(f"  Tags: {trade['tags']}")

    # Notes
    notes = db.execute(
        "SELECT * FROM trade_notes WHERE trade_id = ? ORDER BY timestamp", (trade_id,)
    ).fetchall()

    if notes:
        print(f"\n  Notes:")
        for n in notes:
            ts = datetime.fromisoformat(n["timestamp"]).strftime("%Y-%m-%d %H:%M")
            print(f"    [{ts}] {n['content']}")

    db.close()
    return 0


def cmd_report(args: list[str]) -> int:
    """Performance report with loss analysis."""
    parser = argparse.ArgumentParser(prog="trade_tool.py report", description="Performance report")
    parser.add_argument("--days", type=int, default=7, help="Lookback period in days (default: 7)")
    parser.add_argument("--strategy", type=str, default=None, help="Filter by strategy")

    try:
        parsed = parser.parse_args(args)
    except SystemExit:
        return 1

    db = get_db()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=parsed.days)).isoformat()

    # Closed trades in the window
    query = "SELECT * FROM trades WHERE status = 'closed' AND exit_time >= ?"
    params: list = [cutoff]
    if parsed.strategy:
        query += " AND strategy = ?"
        params.append(parsed.strategy)
    query += " ORDER BY exit_time"
    closed = db.execute(query, params).fetchall()

    # Open trades
    open_query = "SELECT * FROM trades WHERE status = 'open'"
    open_params: list = []
    if parsed.strategy:
        open_query += " AND strategy = ?"
        open_params.append(parsed.strategy)
    open_query += " ORDER BY entry_time"
    open_trades = db.execute(open_query, open_params).fetchall()

    # Date range
    end_date = datetime.now(timezone.utc).strftime("%b %d")
    start_date = (datetime.now(timezone.utc) - timedelta(days=parsed.days)).strftime("%b %d")

    print(f"TRADE REPORT — Last {parsed.days} Days ({start_date} - {end_date})")
    print("=" * 50)

    if not closed and not open_trades:
        print("\nNo trades found in this period.")
        db.close()
        return 0

    # Summary stats
    if closed:
        wins = [t for t in closed if t["pnl_dollars"] is not None and t["pnl_dollars"] > 0]
        losses = [t for t in closed if t["pnl_dollars"] is not None and t["pnl_dollars"] <= 0]
        total_pnl = sum(t["pnl_dollars"] for t in closed if t["pnl_dollars"] is not None)
        win_count = len(wins)
        loss_count = len(losses)
        win_rate = (win_count / len(closed) * 100) if closed else 0

        print(f"\nSUMMARY")
        print(f"  Trades: {len(closed)} closed, {len(open_trades)} open")
        print(f"  Win/Loss: {win_count}W / {loss_count}L ({win_rate:.0f}%)")

        sign = "+" if total_pnl >= 0 else ""
        print(f"  Total P&L: {sign}${total_pnl:,.2f}")

        if wins:
            avg_win_pnl = sum(t["pnl_dollars"] for t in wins) / len(wins)
            avg_win_pct = sum(t["pnl_pct"] for t in wins) / len(wins)
            print(f"  Avg Win: +${avg_win_pnl:,.2f} (+{avg_win_pct:.1f}%)", end="")
        if losses:
            avg_loss_pnl = sum(t["pnl_dollars"] for t in losses) / len(losses)
            avg_loss_pct = sum(t["pnl_pct"] for t in losses) / len(losses)
            if wins:
                print(f" | Avg Loss: ${avg_loss_pnl:,.2f} ({avg_loss_pct:.1f}%)")
            else:
                print(f"  Avg Loss: ${avg_loss_pnl:,.2f} ({avg_loss_pct:.1f}%)")
        elif wins:
            print()

        # Best / worst
        if closed:
            best = max(closed, key=lambda t: t["pnl_dollars"] or 0)
            worst = min(closed, key=lambda t: t["pnl_dollars"] or 0)
            best_sign = "+" if (best["pnl_dollars"] or 0) >= 0 else ""
            worst_sign = "+" if (worst["pnl_dollars"] or 0) >= 0 else ""
            print(f"  Best: #{best['id']} {best['symbol']} {best_sign}${best['pnl_dollars']:,.2f}"
                  f" | Worst: #{worst['id']} {worst['symbol']} {worst_sign}${worst['pnl_dollars']:,.2f}")

        # By strategy
        strategies: dict[str, list] = {}
        for t in closed:
            strategies.setdefault(t["strategy"], []).append(t)

        if len(strategies) > 1 or (len(strategies) == 1 and not parsed.strategy):
            print(f"\nBY STRATEGY")
            for strat, trades in strategies.items():
                s_wins = len([t for t in trades if t["pnl_dollars"] and t["pnl_dollars"] > 0])
                s_losses = len(trades) - s_wins
                s_pnl = sum(t["pnl_dollars"] for t in trades if t["pnl_dollars"] is not None)
                s_sign = "+" if s_pnl >= 0 else ""
                print(f"  {strat}: {len(trades)} trades, {s_wins}W/{s_losses}L, {s_sign}${s_pnl:,.2f}")

        # Closed trades list
        print(f"\nCLOSED TRADES")
        for t in closed:
            sign = "+" if (t["pnl_dollars"] or 0) >= 0 else ""
            thesis_snip = (t["entry_thesis"] or "")[:50]
            print(f"  #{t['id']:<3} {t['symbol']:<10} {t['side']:<5} {sign}${t['pnl_dollars']:>8,.2f} "
                  f"({sign}{t['pnl_pct']:.1f}%)  \"{thesis_snip}\"")

        # Loss analysis
        if losses:
            print(f"\nLOSS ANALYSIS")
            for t in losses:
                thesis = (t["entry_thesis"] or "—")[:60]
                reason = (t["exit_reason"] or "—")[:60]
                print(f"  #{t['id']}: Thesis: \"{thesis}\" -> Exit: \"{reason}\"")

    elif not closed:
        print(f"\nNo closed trades in the last {parsed.days} days.")

    # Open positions
    if open_trades:
        print(f"\nOPEN POSITIONS")
        for t in open_trades:
            entry_dt = datetime.fromisoformat(t["entry_time"]).strftime("%Y-%m-%d")
            print(f"  #{t['id']:<3} {t['symbol']:<10} {t['side']:<5} ${t['entry_price']:>10,.2f}  "
                  f"{t['strategy']:<25} {entry_dt}")

    db.close()
    return 0


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
COMMANDS = {
    "open": cmd_open,
    "close": cmd_close,
    "note": cmd_note,
    "list": cmd_list,
    "show": cmd_show,
    "report": cmd_report,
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
