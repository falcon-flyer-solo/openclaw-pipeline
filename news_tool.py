#!/usr/bin/env python3
"""News tool — CLI for managing newswire watches.

Han uses this to register, list, check, and manage news watches.
The newswire daemon monitors only explicitly registered watches.

Usage:
    python3 news_tool.py <command> [args...]

Commands:
    register <name> [options]   Register a new news watch
    unregister <name>           Remove a news watch
    list                        Show all registered news watches
    check <name>                One-off fetch + filter test against live feeds
    enable <name>               Enable a disabled watch
    disable <name>              Disable without removing
    feeds                       List configured feed sources
    test-feed <feed-name>       Fetch latest from a specific feed
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PIPELINE_DIR))

import yaml
from newswire import (
    load_config,
    load_env,
    fetch_rss,
    boost_importance,
    llm_score_articles,
    matches_watch,
    CONFIG,
)
import newswire as nw

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
NEWS_WATCHES_FILE = PIPELINE_DIR / "news_watches.json"


# ---------------------------------------------------------------------------
# Watches file management
# ---------------------------------------------------------------------------
def load_watches() -> list[dict]:
    if not NEWS_WATCHES_FILE.exists():
        return []
    with open(NEWS_WATCHES_FILE) as f:
        return json.load(f)


def save_watches(watches: list[dict]) -> None:
    with open(NEWS_WATCHES_FILE, "w") as f:
        json.dump(watches, f, indent=2)
        f.write("\n")


def find_watch(watches: list[dict], name: str) -> dict | None:
    for w in watches:
        if w["name"] == name:
            return w
    return None


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def cmd_register(args: list[str]) -> int:
    """Register a new news watch."""
    parser = argparse.ArgumentParser(prog="news_tool.py register", description="Register a news watch")
    parser.add_argument("name", help="Watch name (unique identifier)")
    parser.add_argument("--currencies", type=str, default="", help="Comma-separated crypto tickers (e.g., BTC,ETH)")
    parser.add_argument("--include", type=str, default="", help="Comma-separated keywords to include")
    parser.add_argument("--exclude", type=str, default="", help="Comma-separated keywords to exclude")
    parser.add_argument("--importance", type=str, choices=["low", "medium", "important"], default=None,
                        help="Minimum importance level")
    parser.add_argument("--delivery", type=str, choices=["immediate", "digest"], default="digest",
                        help="Delivery mode (default: digest)")
    parser.add_argument("--max-alerts", type=int, default=5, help="Max immediate alerts per hour (default: 5)")
    parser.add_argument("--digest-interval", type=int, default=30, help="Digest interval in minutes (default: 30)")
    parser.add_argument("--feeds", type=str, default="", help="Comma-separated feed sources (e.g., coindesk-rss,theblock-rss)")
    parser.add_argument("--description", type=str, default="", help="Human-readable description")

    try:
        parsed = parser.parse_args(args)
    except SystemExit:
        return 1

    name = parsed.name

    # Validate feeds exist in config
    init_env()
    feeds_cfg = nw.CONFIG.get("feeds", {})
    watch_feeds = [f.strip() for f in parsed.feeds.split(",") if f.strip()] if parsed.feeds else []

    for feed in watch_feeds:
        if feed not in feeds_cfg:
            print(f"ERROR: Unknown feed '{feed}'. Available: {', '.join(feeds_cfg.keys())}")
            return 1

    # Build the watch
    watch = {
        "name": name,
        "description": parsed.description or f"News watch: {name}",
        "filters": {
            "currencies": [c.strip().upper() for c in parsed.currencies.split(",") if c.strip()] if parsed.currencies else [],
            "keywords_include": [k.strip() for k in parsed.include.split(",") if k.strip()] if parsed.include else [],
            "keywords_exclude": [k.strip() for k in parsed.exclude.split(",") if k.strip()] if parsed.exclude else [],
            "min_importance": parsed.importance,
            "kinds": [],
        },
        "delivery": parsed.delivery,
        "max_alerts_per_hour": parsed.max_alerts,
        "digest_interval_minutes": parsed.digest_interval,
        "feeds": watch_feeds,
        "enabled": True,
        "registered_at": datetime.now(timezone.utc).isoformat(),
    }

    watches = load_watches()
    existing = find_watch(watches, name)

    if existing:
        # Update in place
        idx = watches.index(existing)
        watches[idx] = watch
        action = "Updated"
    else:
        watches.append(watch)
        action = "Registered"

    save_watches(watches)

    print(f"{action} news watch '{name}'")
    print(f"  Delivery: {watch['delivery']}")
    if watch["filters"]["currencies"]:
        print(f"  Currencies: {', '.join(watch['filters']['currencies'])}")
    if watch["filters"]["keywords_include"]:
        print(f"  Include: {', '.join(watch['filters']['keywords_include'])}")
    if watch["filters"]["keywords_exclude"]:
        print(f"  Exclude: {', '.join(watch['filters']['keywords_exclude'])}")
    if watch["filters"]["min_importance"]:
        print(f"  Min importance: {watch['filters']['min_importance']}")
    if watch["feeds"]:
        print(f"  Feeds: {', '.join(watch['feeds'])}")
    print(f"\nNewswire will pick this up on its next cycle (≤{nw.CONFIG.get('polling', {}).get('interval_seconds', 90)}s).")
    return 0


def cmd_unregister(args: list[str]) -> int:
    if not args:
        print("Usage: news_tool.py unregister <name>")
        return 1

    name = args[0]
    watches = load_watches()
    original_len = len(watches)
    watches = [w for w in watches if w["name"] != name]

    if len(watches) == original_len:
        print(f"No news watch found with name: {name}")
        return 1

    save_watches(watches)
    print(f"Unregistered '{name}'.")
    return 0


def cmd_list(args: list[str]) -> int:
    watches = load_watches()
    if not watches:
        print("No registered news watches.")
        return 0

    print(f"{'Name':<30} {'Delivery':<12} {'Currencies':<15} {'Enabled':>8}")
    print("-" * 68)
    for w in watches:
        enabled = "yes" if w.get("enabled", True) else "no"
        currencies = ", ".join(w.get("filters", {}).get("currencies", [])) or "*"
        print(f"{w['name']:<30} {w.get('delivery', 'digest'):<12} {currencies:<15} {enabled:>8}")
    return 0


def cmd_enable(args: list[str]) -> int:
    return _set_enabled(args, True)


def cmd_disable(args: list[str]) -> int:
    return _set_enabled(args, False)


def _set_enabled(args: list[str], enabled: bool) -> int:
    if not args:
        action = "enable" if enabled else "disable"
        print(f"Usage: news_tool.py {action} <name>")
        return 1

    name = args[0]
    watches = load_watches()
    watch = find_watch(watches, name)
    if not watch:
        print(f"No news watch found with name: {name}")
        return 1

    watch["enabled"] = enabled
    save_watches(watches)
    state = "enabled" if enabled else "disabled"
    print(f"News watch '{name}' {state}.")
    return 0


def cmd_check(args: list[str]) -> int:
    """One-off fetch + filter test against live feeds."""
    use_llm = "--llm" in args
    args = [a for a in args if a != "--llm"]

    if not args:
        print("Usage: news_tool.py check <name> [--llm]")
        return 1

    name = args[0]
    watches = load_watches()
    watch = find_watch(watches, name)
    if not watch:
        print(f"No news watch found with name: {name}")
        return 1

    init_env()

    watch_feeds = watch.get("feeds", [])
    feeds_cfg = nw.CONFIG.get("feeds", {})

    print(f"Checking '{name}' — feeds: {', '.join(watch_feeds) or 'all'}")
    print("-" * 70)

    all_articles = []
    for feed_name, cfg in feeds_cfg.items():
        if not isinstance(cfg, dict) or not cfg.get("enabled", True):
            continue
        if watch_feeds and feed_name not in watch_feeds:
            continue

        feed_type = cfg.get("type", "rss")
        try:
            if feed_type == "rss":
                articles = fetch_rss(feed_name, cfg)
            else:
                continue
            print(f"  Fetched {len(articles)} articles from {feed_name}")
            all_articles.extend(articles)
        except Exception as e:
            print(f"  ERROR fetching {feed_name}: {e}")

    # Apply keyword-based importance scoring
    keywords_cfg = nw.CONFIG.get("importance_keywords", {})
    if keywords_cfg:
        for article in all_articles:
            boost_importance(article, keywords_cfg)

    # Optional LLM scoring
    if use_llm and all_articles:
        print("\n  Running LLM scoring...")
        llm_score_articles(all_articles)

    if not all_articles:
        print("\nNo articles fetched.")
        return 0

    # Match against the watch
    matched = []
    filtered_reasons = {"currency": 0, "keyword_include": 0, "keyword_exclude": 0,
                        "importance": 0, "feed": 0, "kind": 0}

    for article in all_articles:
        if matches_watch(article, watch):
            matched.append(article)
        else:
            # Figure out why it was filtered (for stats)
            filters = watch.get("filters", {})
            if watch_feeds and article["source"] not in watch_feeds:
                filtered_reasons["feed"] += 1
            elif filters.get("currencies") and not any(
                c.upper() in [ac.upper() for ac in article["currencies"]]
                for c in filters["currencies"]
            ):
                filtered_reasons["currency"] += 1
            elif filters.get("keywords_exclude") and any(
                kw.lower() in (article["title"] + " " + article.get("summary", "")).lower()
                for kw in filters["keywords_exclude"]
            ):
                filtered_reasons["keyword_exclude"] += 1
            elif filters.get("keywords_include") and not any(
                kw.lower() in (article["title"] + " " + article.get("summary", "")).lower()
                for kw in filters["keywords_include"]
            ):
                filtered_reasons["keyword_include"] += 1
            elif filters.get("min_importance"):
                filtered_reasons["importance"] += 1
            else:
                filtered_reasons["kind"] += 1

    print(f"\n  Matches: {len(matched)}")
    if matched:
        for i, a in enumerate(matched[:10], 1):
            currencies_str = f" | {', '.join(a['currencies'])}" if a["currencies"] else ""
            print(f"  [{i}] \"{a['title']}\" ({a['importance']})")
            print(f"      {a['source']} | {a['published_at']}{currencies_str}")
            print(f"      {a['url']}")
        if len(matched) > 10:
            print(f"  ... and {len(matched) - 10} more")

    # Show filter stats
    total_filtered = len(all_articles) - len(matched)
    if total_filtered:
        reasons = [f"{v} {k}" for k, v in filtered_reasons.items() if v > 0]
        print(f"\n  Filtered out: {total_filtered} articles ({', '.join(reasons)})")

    return 0


def cmd_feeds(args: list[str]) -> int:
    """List configured feed sources."""
    init_env()
    feeds_cfg = nw.CONFIG.get("feeds", {})

    if not feeds_cfg:
        print("No feeds configured in newswire.yaml.")
        return 0

    print(f"{'Feed':<25} {'Type':<15} {'Enabled':>8}")
    print("-" * 50)
    for name, cfg in feeds_cfg.items():
        if not isinstance(cfg, dict):
            continue
        feed_type = cfg.get("type", "rss")
        enabled = "yes" if cfg.get("enabled", True) else "no"
        print(f"{name:<25} {feed_type:<15} {enabled:>8}")

    return 0


def cmd_test_feed(args: list[str]) -> int:
    """Fetch latest from a specific feed source."""
    use_llm = "--llm" in args
    args = [a for a in args if a != "--llm"]

    if not args:
        print("Usage: news_tool.py test-feed <feed-name> [--llm]")
        return 1

    feed_name = args[0]
    init_env()
    feeds_cfg = nw.CONFIG.get("feeds", {})

    if feed_name not in feeds_cfg:
        print(f"Unknown feed: {feed_name}")
        print(f"Available: {', '.join(feeds_cfg.keys())}")
        return 1

    cfg = feeds_cfg[feed_name]
    feed_type = cfg.get("type", "rss")

    print(f"Fetching from '{feed_name}' ({feed_type})...")

    try:
        if feed_type == "rss":
            articles = fetch_rss(feed_name, cfg)
        else:
            print(f"Unknown feed type: {feed_type}")
            return 1
    except Exception as e:
        print(f"ERROR: {e}")
        return 1

    # Apply keyword-based importance scoring
    keywords_cfg = nw.CONFIG.get("importance_keywords", {})
    if keywords_cfg:
        for article in articles:
            boost_importance(article, keywords_cfg)

    # Optional LLM scoring
    if use_llm and articles:
        print("Running LLM scoring...")
        llm_score_articles(articles)

    print(f"Fetched {len(articles)} articles\n")

    for i, a in enumerate(articles[:15], 1):
        currencies_str = f" [{', '.join(a['currencies'])}]" if a["currencies"] else ""
        print(f"{i:>3}. {a['title']}")
        print(f"     {a['source']} | {a['importance']} | {a['published_at']}{currencies_str}")
        print(f"     {a['url']}")
        print()

    if len(articles) > 15:
        print(f"... and {len(articles) - 15} more")

    return 0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def init_env():
    """Load .env and newswire config."""
    load_env()
    nw.CONFIG = load_config()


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
    "feeds": cmd_feeds,
    "test-feed": cmd_test_feed,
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
