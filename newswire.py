#!/usr/bin/env python3
"""Newswire — event-driven news feed monitor for the OpenClaw trading pipeline.

Polls RSS feeds, deduplicates articles, scores importance by keyword matching,
matches against registered news watches, and POSTs alerts to the OpenClaw
hooks API. Han wakes up, reads the news, and makes qualitative decisions.

Run:  python3 newswire.py
Stop: SIGTERM / SIGINT (systemd-friendly)
Reload config: SIGHUP
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import signal
import sys
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import yaml

# ---------------------------------------------------------------------------
# Globals
# ---------------------------------------------------------------------------
PIPELINE_DIR = Path(__file__).resolve().parent
CONFIG: dict[str, Any] = {}
RUNNING = True
log = logging.getLogger("newswire")

# Per-watch rate limiter: watch_name -> list of send timestamps
_alert_timestamps: dict[str, list[float]] = {}

# Digest buffer: watch_name -> list of article dicts
_digest_buffer: dict[str, list[dict]] = {}


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
def load_config(path: str = None) -> dict:
    if path is None:
        path = str(PIPELINE_DIR / "newswire.yaml")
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
# Article schema (plain dict)
# ---------------------------------------------------------------------------
def make_article(
    *,
    id: str,
    title: str,
    url: str,
    source: str,
    published_at: str,
    currencies: list[str],
    kind: str,
    importance: str,
    votes: dict | None = None,
    summary: str = "",
) -> dict:
    return {
        "id": id,
        "title": title,
        "url": url,
        "source": source,
        "published_at": published_at,
        "currencies": currencies,
        "kind": kind,
        "importance": importance,
        "votes": votes,
        "summary": summary,
    }


# ---------------------------------------------------------------------------
# Feed: RSS
# ---------------------------------------------------------------------------
def fetch_rss(feed_name: str, feed_cfg: dict) -> list[dict]:
    """Fetch articles from an RSS/Atom feed."""
    url = feed_cfg.get("url", "")
    if not url:
        log.warning("RSS feed '%s': no URL configured", feed_name)
        return []

    default_importance = feed_cfg.get("default_importance", "medium")
    known_tickers = CONFIG.get("known_tickers", [])

    try:
        req = urllib.request.Request(url, headers={"User-Agent": "newswire/1.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            xml_bytes = resp.read()
    except Exception as e:
        log.error("RSS '%s' fetch failed: %s", feed_name, e)
        return []

    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as e:
        log.error("RSS '%s' parse failed: %s", feed_name, e)
        return []

    articles = []

    # Detect RSS 2.0 vs Atom
    if root.tag == "rss" or root.find("channel") is not None:
        items = root.findall(".//item")
        for item in items:
            title = _xml_text(item, "title")
            link = _xml_text(item, "link")
            desc = _xml_text(item, "description")
            pub_date = _xml_text(item, "pubDate")
            guid = _xml_text(item, "guid") or link

            article_id = f"rss-{feed_name}-{_hash(guid or (title + link))}"
            currencies = _detect_tickers(title + " " + desc, known_tickers)

            articles.append(make_article(
                id=article_id,
                title=title,
                url=link,
                source=feed_name,
                published_at=pub_date,
                currencies=currencies,
                kind="rss",
                importance=default_importance,
                summary=_strip_html(desc)[:200],
            ))
    else:
        # Atom feed
        ns = {"atom": "http://www.w3.org/2005/Atom"}
        entries = root.findall("atom:entry", ns) or root.findall("entry")
        # Also try without namespace
        if not entries:
            entries = root.findall("{http://www.w3.org/2005/Atom}entry")

        for entry in entries:
            title = _xml_text(entry, "title") or _xml_text(entry, "atom:title", ns)
            link_el = entry.find("link") or entry.find("atom:link", ns)
            link = (link_el.get("href", "") if link_el is not None else "")
            summary = (_xml_text(entry, "summary") or _xml_text(entry, "atom:summary", ns)
                       or _xml_text(entry, "content") or _xml_text(entry, "atom:content", ns))
            pub_date = (_xml_text(entry, "published") or _xml_text(entry, "atom:published", ns)
                        or _xml_text(entry, "updated") or _xml_text(entry, "atom:updated", ns))
            entry_id = (_xml_text(entry, "id") or _xml_text(entry, "atom:id", ns) or link)

            article_id = f"rss-{feed_name}-{_hash(entry_id or (title + link))}"
            currencies = _detect_tickers(title + " " + (summary or ""), known_tickers)

            articles.append(make_article(
                id=article_id,
                title=title,
                url=link,
                source=feed_name,
                published_at=pub_date,
                currencies=currencies,
                kind="rss",
                importance=default_importance,
                summary=_strip_html(summary or "")[:200],
            ))

    log.debug("RSS '%s': fetched %d articles", feed_name, len(articles))
    return articles


def _xml_text(el: ET.Element, tag: str, ns: dict = None) -> str:
    """Get text content of a child element."""
    child = el.find(tag, ns) if ns else el.find(tag)
    return (child.text or "").strip() if child is not None else ""


def _strip_html(text: str) -> str:
    """Rough HTML tag stripping."""
    return re.sub(r"<[^>]+>", "", text).strip()


def _hash(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:16]


def _detect_tickers(text: str, known: list[str]) -> list[str]:
    """Scan text for known crypto tickers. Simple word-boundary match."""
    found = []
    text_upper = text.upper()
    # Full name mappings for common cryptos
    name_map = {
        "BITCOIN": "BTC", "ETHEREUM": "ETH", "SOLANA": "SOL",
        "DOGECOIN": "DOGE", "CARDANO": "ADA", "RIPPLE": "XRP",
        "LITECOIN": "LTC", "POLKADOT": "DOT", "AVALANCHE": "AVAX",
        "CHAINLINK": "LINK",
    }
    for name, ticker in name_map.items():
        if name in text_upper and ticker not in found:
            found.append(ticker)
    for ticker in known:
        # Word boundary check to avoid false positives (e.g., "LINK" in "LINKING")
        if re.search(rf"\b{re.escape(ticker)}\b", text_upper):
            if ticker not in found:
                found.append(ticker)
    return found


# ---------------------------------------------------------------------------
# Importance scoring
# ---------------------------------------------------------------------------
def boost_importance(article: dict, keywords_cfg: dict) -> None:
    """Boost article importance based on keyword matches in title + summary.

    Scans against configured keyword lists using word-boundary matching.
    Mutates article["importance"] in place.
    """
    text = article.get("title", "") + " " + article.get("summary", "")

    for kw in keywords_cfg.get("important", []):
        if re.search(rf"\b{re.escape(kw)}\b", text, re.IGNORECASE):
            article["importance"] = "important"
            return

    if article["importance"] == "low":
        for kw in keywords_cfg.get("medium", []):
            if re.search(rf"\b{re.escape(kw)}\b", text, re.IGNORECASE):
                article["importance"] = "medium"
                return


# ---------------------------------------------------------------------------
# LLM importance scoring
# ---------------------------------------------------------------------------
def llm_score_articles(articles: list[dict]) -> None:
    """Score articles using an LLM. Only upgrades importance, never downgrades.

    Reads config from CONFIG["scoring"]. All failures are non-fatal — articles
    keep their keyword-based scores if anything goes wrong.
    """
    scoring_cfg = CONFIG.get("scoring", {})
    if not scoring_cfg.get("enabled", False):
        return
    if not articles:
        return

    api_key = os.environ.get(scoring_cfg.get("api_key_env", "OPENAI_API_KEY"), "")
    if not api_key:
        log.warning("LLM scoring: no API key found in env var '%s'",
                     scoring_cfg.get("api_key_env", "OPENAI_API_KEY"))
        return

    model = scoring_cfg.get("model", "gpt-4.1-nano")
    api_base = scoring_cfg.get("api_base", "https://api.openai.com/v1").rstrip("/")
    timeout = scoring_cfg.get("timeout_seconds", 15)
    max_batch = scoring_cfg.get("max_articles_per_batch", 20)
    system_prompt = scoring_cfg.get("prompt", "")

    # Truncate to max batch size
    batch = articles[:max_batch]

    # Build minimal article summaries for the LLM
    article_items = []
    for a in batch:
        article_items.append({
            "id": a["id"],
            "title": a.get("title", ""),
            "source": a.get("source", ""),
            "summary": a.get("summary", "")[:200],
            "currencies": a.get("currencies", []),
        })

    user_content = json.dumps(article_items)

    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt.strip()},
            {"role": "user", "content": user_content},
        ],
        "temperature": 0,
    }

    url = f"{api_base}/chat/completions"
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode())
    except Exception as e:
        log.warning("LLM scoring: API call failed: %s", e)
        return

    # Extract the response text
    try:
        text = body["choices"][0]["message"]["content"].strip()
    except (KeyError, IndexError):
        log.warning("LLM scoring: unexpected response structure")
        return

    # Strip markdown code fences if present
    if text.startswith("```"):
        lines = text.split("\n")
        # Remove first and last fence lines
        lines = [l for l in lines if not l.strip().startswith("```")]
        text = "\n".join(lines).strip()

    try:
        scores = json.loads(text)
    except json.JSONDecodeError:
        log.warning("LLM scoring: failed to parse response as JSON: %.200s", text)
        return

    if not isinstance(scores, list):
        log.warning("LLM scoring: response is not a JSON array")
        return

    # Build lookup: id -> llm importance
    score_map = {}
    for item in scores:
        if isinstance(item, dict) and "id" in item and "importance" in item:
            imp = item["importance"]
            if imp in IMPORTANCE_LEVELS:
                score_map[item["id"]] = imp

    # Apply scores — only upgrade, never downgrade
    upgraded = 0
    scored = 0
    for a in batch:
        llm_imp = score_map.get(a["id"])
        if llm_imp is None:
            continue
        scored += 1
        current_level = IMPORTANCE_LEVELS.get(a["importance"], 0)
        llm_level = IMPORTANCE_LEVELS.get(llm_imp, 0)
        if llm_level > current_level:
            log.debug("LLM upgrade: '%s' %s -> %s", a["title"][:60], a["importance"], llm_imp)
            a["importance"] = llm_imp
            upgraded += 1

    log.info("LLM scoring: %d/%d articles scored, %d upgraded", scored, len(batch), upgraded)


# ---------------------------------------------------------------------------
# Feed dispatcher
# ---------------------------------------------------------------------------
def init_feeds() -> list[tuple[str, str, dict]]:
    """Return list of (feed_name, feed_type, feed_config) for enabled feeds."""
    feeds_cfg = CONFIG.get("feeds", {})
    active = []
    for name, cfg in feeds_cfg.items():
        if not isinstance(cfg, dict):
            continue
        if not cfg.get("enabled", True):
            continue
        feed_type = cfg.get("type", "rss")
        active.append((name, feed_type, cfg))
    return active


def fetch_all(feeds: list[tuple[str, str, dict]]) -> list[dict]:
    """Fetch articles from all enabled feeds."""
    all_articles = []
    for name, feed_type, cfg in feeds:
        try:
            if feed_type == "rss":
                articles = fetch_rss(name, cfg)
            else:
                log.warning("Unknown feed type '%s' for feed '%s'", feed_type, name)
                continue
            all_articles.extend(articles)
        except Exception as e:
            log.error("Feed '%s' error: %s", name, e)

    # Apply keyword-based importance scoring
    keywords_cfg = CONFIG.get("importance_keywords", {})
    if keywords_cfg:
        for article in all_articles:
            boost_importance(article, keywords_cfg)

    return all_articles


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------
class DeduplicateTracker:
    """Rolling window of seen article IDs. Persisted to disk."""

    def __init__(self, state_file: Path, window_hours: int = 24):
        self.state_file = state_file
        self.window_seconds = window_hours * 3600
        self.seen: dict[str, float] = {}
        self._load()

    def is_new(self, article_id: str) -> bool:
        return article_id not in self.seen

    def mark_seen(self, article_id: str):
        self.seen[article_id] = time.time()

    def prune(self):
        cutoff = time.time() - self.window_seconds
        self.seen = {k: v for k, v in self.seen.items() if v > cutoff}

    def save(self):
        self.prune()
        try:
            fd, tmp = tempfile.mkstemp(dir=str(self.state_file.parent), suffix=".tmp")
            with os.fdopen(fd, "w") as f:
                json.dump(self.seen, f)
            os.replace(tmp, str(self.state_file))
        except Exception as e:
            log.error("Failed to save dedup state: %s", e)

    def _load(self):
        if not self.state_file.exists():
            return
        try:
            with open(self.state_file) as f:
                self.seen = json.load(f)
            self.prune()
            log.info("Loaded %d seen article IDs from dedup state", len(self.seen))
        except Exception as e:
            log.warning("Failed to load dedup state: %s — starting fresh", e)
            self.seen = {}


# ---------------------------------------------------------------------------
# News watches
# ---------------------------------------------------------------------------
NEWS_WATCHES_FILE = PIPELINE_DIR / "news_watches.json"


def load_news_watches() -> list[dict]:
    """Load registered news watches. Returns enabled watches only."""
    if not NEWS_WATCHES_FILE.exists():
        return []
    try:
        with open(NEWS_WATCHES_FILE) as f:
            watches = json.load(f)
        return [w for w in watches if w.get("enabled", True)]
    except (json.JSONDecodeError, OSError) as e:
        log.error("Failed to load news_watches.json: %s", e)
        return []


# ---------------------------------------------------------------------------
# Watch matching
# ---------------------------------------------------------------------------
IMPORTANCE_LEVELS = {"low": 0, "medium": 1, "important": 2}


def matches_watch(article: dict, watch: dict) -> bool:
    """Check if an article matches a watch's filters."""
    filters = watch.get("filters", {})

    # Feed filter — only process articles from feeds this watch subscribes to
    watch_feeds = watch.get("feeds", [])
    if watch_feeds and article["source"] not in watch_feeds:
        return False

    # Currency filter
    currencies = filters.get("currencies", [])
    if currencies:
        if not any(c.upper() in [ac.upper() for ac in article["currencies"]] for c in currencies):
            return False

    # Keyword include (any match in title + summary)
    include_kw = filters.get("keywords_include", [])
    if include_kw:
        text = (article["title"] + " " + article.get("summary", "")).lower()
        if not any(kw.lower() in text for kw in include_kw):
            return False

    # Keyword exclude (any match disqualifies)
    exclude_kw = filters.get("keywords_exclude", [])
    if exclude_kw:
        text = (article["title"] + " " + article.get("summary", "")).lower()
        if any(kw.lower() in text for kw in exclude_kw):
            return False

    # Importance filter
    min_importance = filters.get("min_importance")
    if min_importance:
        article_level = IMPORTANCE_LEVELS.get(article["importance"], 0)
        required_level = IMPORTANCE_LEVELS.get(min_importance, 0)
        if article_level < required_level:
            return False

    # Kind filter
    kinds = filters.get("kinds", [])
    if kinds and article["kind"] not in kinds:
        return False

    return True


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------
def can_send_immediate(watch_name: str) -> bool:
    """Check per-watch rate limit for immediate alerts."""
    max_per_hour = CONFIG.get("rate_limit", {}).get("max_immediate_per_hour", 5)
    now = time.time()
    timestamps = _alert_timestamps.get(watch_name, [])
    # Prune older than 1 hour
    timestamps = [t for t in timestamps if now - t < 3600]
    _alert_timestamps[watch_name] = timestamps
    return len(timestamps) < max_per_hour


def record_send(watch_name: str):
    _alert_timestamps.setdefault(watch_name, []).append(time.time())


def dispatch_article(article: dict, watch: dict):
    """Route a matching article to immediate or digest delivery."""
    watch_name = watch["name"]
    delivery = watch.get("delivery", "digest")

    if delivery == "immediate":
        if can_send_immediate(watch_name):
            send_immediate_alert(article, watch)
            record_send(watch_name)
        else:
            log.info("Rate limit hit for '%s' — queuing to digest", watch_name)
            _digest_buffer.setdefault(watch_name, []).append(article)
    else:
        _digest_buffer.setdefault(watch_name, []).append(article)


def send_immediate_alert(article: dict, watch: dict) -> bool:
    """POST a single news article alert to the hooks API."""
    oc = CONFIG.get("openclaw", {})
    url = oc.get("hooks_url", "http://127.0.0.1:18789/hooks/agent")
    token = os.environ.get(oc.get("hooks_token_env", "OPENCLAW_HOOKS_TOKEN"), "")

    if not token:
        log.error("No hooks token — cannot send alert")
        return False

    watch_name = watch["name"]

    lines = [
        f"**NEWSWIRE ALERT** — Watch: `{watch_name}`",
        "",
        f"**{article['title']}**",
        f"Source: {article['source']} | {article['kind']} | Importance: {article['importance']}",
        f"Published: {article['published_at']}",
        f"URL: {article['url']}",
    ]

    if article["currencies"]:
        lines.append(f"Currencies: {', '.join(article['currencies'])}")

    if article.get("votes"):
        v = article["votes"]
        lines.append(f"Votes: {v.get('positive', 0)} bullish / "
                     f"{v.get('negative', 0)} bearish / "
                     f"{v.get('important', 0)} important")

    if article.get("summary") and article["summary"] != article["title"]:
        lines.append("")
        lines.append(article["summary"])

    lines.append("")
    lines.append("---")
    lines.append("Evaluate this news. Does it affect any active strategies? Is this noise or signal?")

    message = "\n".join(lines)

    payload = {
        "message": message,
        "name": f"Newswire-{watch_name}",
        "sessionKey": f"hook:newswire:{watch_name}",
        "deliver": oc.get("deliver", True),
        "channel": oc.get("channel", "discord"),
        "model": oc.get("model", "openrouter/google/gemini-2.5-flash"),
        "timeoutSeconds": oc.get("timeout_seconds", 90),
    }

    return _post_hook(payload, f"immediate alert for '{watch_name}'")


def send_digest(watch_name: str, articles: list[dict]) -> bool:
    """POST a batched digest of articles to the hooks API."""
    oc = CONFIG.get("openclaw", {})
    url = oc.get("hooks_url", "http://127.0.0.1:18789/hooks/agent")
    token = os.environ.get(oc.get("hooks_token_env", "OPENCLAW_HOOKS_TOKEN"), "")

    if not token:
        log.error("No hooks token — cannot send digest")
        return False

    lines = [
        f"**NEWSWIRE DIGEST** — Watch: `{watch_name}` ({len(articles)} articles)",
        "",
    ]

    for i, article in enumerate(articles[:20], 1):  # Cap at 20 items
        currencies_str = f" | {', '.join(article['currencies'])}" if article["currencies"] else ""
        lines.append(f"{i}. **{article['title']}** ({article['importance']})")
        lines.append(f"   {article['source']} | {article['published_at']}{currencies_str}")
        lines.append(f"   {article['url']}")
        lines.append("")

    if len(articles) > 20:
        lines.append(f"... and {len(articles) - 20} more articles")
        lines.append("")

    lines.append("---")
    lines.append("Review these headlines. Flag anything that affects active positions or pending strategy setups.")

    message = "\n".join(lines)

    payload = {
        "message": message,
        "name": f"Newswire-{watch_name}-digest",
        "sessionKey": f"hook:newswire:{watch_name}:digest",
        "deliver": oc.get("deliver", True),
        "channel": oc.get("channel", "discord"),
        "model": oc.get("model", "openrouter/google/gemini-2.5-flash"),
        "timeoutSeconds": oc.get("timeout_seconds", 90),
    }

    return _post_hook(payload, f"digest for '{watch_name}'")


def _post_hook(payload: dict, desc: str) -> bool:
    """POST a payload to the OpenClaw hooks API."""
    oc = CONFIG.get("openclaw", {})
    url = oc.get("hooks_url", "http://127.0.0.1:18789/hooks/agent")
    token = os.environ.get(oc.get("hooks_token_env", "OPENCLAW_HOOKS_TOKEN"), "")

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
            log.info("Sent %s — HTTP %s", desc, resp.status)
            return True
    except urllib.error.HTTPError as e:
        log.error("Hook HTTP error for %s: %s %s", desc, e.code, e.read().decode()[:200])
        return False
    except Exception as e:
        log.error("Hook failed for %s: %s", desc, e)
        return False


def flush_digests():
    """Send all accumulated digest buffers."""
    for watch_name in list(_digest_buffer.keys()):
        articles = _digest_buffer.get(watch_name, [])
        if not articles:
            continue
        log.info("Flushing digest for '%s' — %d articles", watch_name, len(articles))
        send_digest(watch_name, articles)
        _digest_buffer[watch_name] = []


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def setup_logging():
    log_cfg = CONFIG.get("logging", {})
    level = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)

    log.setLevel(level)
    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    ch = logging.StreamHandler()
    ch.setFormatter(formatter)
    log.addHandler(ch)

    log_file = log_cfg.get("file")
    if log_file:
        fh = RotatingFileHandler(
            log_file,
            maxBytes=log_cfg.get("max_bytes", 5 * 1024 * 1024),
            backupCount=log_cfg.get("backup_count", 3),
        )
        fh.setFormatter(formatter)
        log.addHandler(fh)


def run_cycle(feeds: list[tuple[str, str, dict]], dedup: DeduplicateTracker, quiet: bool = False):
    """One poll cycle: fetch → dedup → match → dispatch.

    If quiet=True, articles are fetched and marked seen but not dispatched.
    Used on startup to catch up without flooding alerts.
    """
    watches = load_news_watches()
    if not watches and not quiet:
        log.debug("No registered news watches.")
        return

    articles = fetch_all(feeds)
    if not articles:
        log.debug("No articles fetched this cycle.")
        return

    # Collect new articles first (before marking seen)
    new_articles = [a for a in articles if dedup.is_new(a["id"])]

    if not new_articles:
        return

    # LLM scoring on the new batch (skip during quiet/startup)
    if not quiet:
        llm_score_articles(new_articles)

    # Mark seen + dispatch
    match_count = 0
    for article in new_articles:
        dedup.mark_seen(article["id"])

        if not quiet:
            for watch in watches:
                if matches_watch(article, watch):
                    match_count += 1
                    dispatch_article(article, watch)

    if quiet:
        log.info("Startup catch-up: marked %d articles as seen (no alerts)", len(new_articles))
    else:
        log.info("Cycle: %d new articles, %d watch matches", len(new_articles), match_count)

    dedup.save()


def main():
    global CONFIG, RUNNING

    CONFIG = load_config()
    setup_logging()

    log.info("Newswire starting up")

    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGHUP, handle_reload)

    load_env()

    feeds = init_feeds()
    if not feeds:
        log.warning("No enabled feeds configured. Check newswire.yaml.")

    log.info("Active feeds: %s", ", ".join(name for name, _, _ in feeds))

    poll_interval = CONFIG.get("polling", {}).get("interval_seconds", 90)
    log.info("Polling interval: %ds", poll_interval)

    dedup_cfg = CONFIG.get("dedup", {})
    state_file = PIPELINE_DIR / dedup_cfg.get("state_file", "newswire_seen.json")
    dedup = DeduplicateTracker(state_file, dedup_cfg.get("window_hours", 24))

    digest_interval = CONFIG.get("digest", {}).get("interval_seconds", 1800)
    last_digest_flush = time.time()

    # Startup check — quiet mode: populate dedup tracker without dispatching alerts
    if CONFIG.get("polling", {}).get("startup_check", True):
        log.info("Running startup catch-up (quiet)...")
        try:
            run_cycle(feeds, dedup, quiet=True)
        except Exception as e:
            log.error("Startup fetch failed: %s", e)

    # Main loop
    while RUNNING:
        try:
            time.sleep(poll_interval)
            if not RUNNING:
                break

            run_cycle(feeds, dedup)

            # Flush digests if interval elapsed
            if time.time() - last_digest_flush >= digest_interval:
                flush_digests()
                last_digest_flush = time.time()

        except Exception as e:
            log.error("Cycle error: %s", e)

    # Final flush on shutdown
    log.info("Flushing remaining digests before shutdown...")
    flush_digests()
    dedup.save()
    log.info("Newswire stopped.")


if __name__ == "__main__":
    main()
