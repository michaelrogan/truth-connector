"""
Truth Social presidential-post MCP Connector (SRC-TRUTHSOCIAL)
==============================================================

Serves SRC-TRUTHSOCIAL for the TSF framework — the #1 build gap in the blueprint.
It delivers a timestamped feed of @realDonaldTrump's Truth Social posts for:
  * Channel A (line 274): named-ticker praise / attack / "buy" post -> same-day
    abnormal-return event study (P0 trigger).
  * Module 9 (line 285): the post timeline for escalation->reversal sequence reads.
  * Module 10 (line 287): praise<->attack flip detection on Targets-Map names.

ACCESS — done honestly:
  truthsocial.com itself sits behind Cloudflare BotManagement, so hitting it
  directly from a cloud host is blocked. Instead this reads the PUBLIC RSS feed
  published by trumpstruth.org ("Trump's Truth," Defending Democracy Together) —
  an open, syndication-intended archive of the president's Truth posts, with date
  filtering. Being an archive, it also satisfies the blueprint's PIT_NONE
  "self-archive every post" requirement (deleted posts are retained).

  Scope = the PRESIDENTIAL Truth Social feed (the blueprint's Channel A primary).
  X/Twitter is not covered (X API is paid-tiered). PUBLIC patterns only — no MNPI.

Tools:
  * recent_posts      -> timestamped posts (Module 9 sequence / raw archive)
  * scan_endorsements -> posts naming tickers/watchlist names + praise/attack/buy
                         tone (Channel A trigger; Module 10 flip layer)
  * search_posts      -> keyword filter (a target name, "tariff", a country, "buy")

Data access (per blueprint): cost MID->FREE via the public archive, REALTIME,
PIT_NONE (archive mitigates), LIC_TOS_CHECK. No API key. Key = post_id + ts.

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import html
import os
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from xml.etree import ElementTree as ET

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

FEED_URL = os.environ.get("TRUTHSOCIAL_FEED_URL", "https://www.trumpstruth.org/feed")
MAX_RPS = float(os.environ.get("TRUTHSOCIAL_MAX_RPS", "2"))

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("truth-social", transport_security=_security)

# Heuristic tone lexicons (clearly indicative, not definitive).
PRAISE = ["great job", "tremendous", "fantastic", "incredible", "the best",
          "amazing", "strongly endorse", "complete and total endorsement",
          "doing a great job", "wonderful", "brilliant", "respected", "hero",
          "genius", "outstanding", "love "]
ATTACK = ["terrible", "disaster", "failing", "weak", "horrible", "fake",
          "loser", "pathetic", "disgrace", "should be ashamed", "corrupt",
          "crooked", "lightweight", "nasty", "low energy", "low-energy",
          "incompetent", "enemy", "witch hunt", "total loser", "dumb"]
BUY = ["great time to buy", "time to buy", "buy buy buy", "best time to invest",
       "buy stocks", "will boom", "going to boom", "this is a great time"]

_CASHTAG = re.compile(r"\$([A-Za-z]{1,5})\b")
_TAG = re.compile(r"<[^>]+>")


# ----------------------------------------------------------------------------
# HTTP + feed parsing
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            d = time.monotonic() - self._last
            if d < self._min:
                await asyncio.sleep(self._min - d)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


async def _fetch_feed(start_date: str | None, end_date: str | None) -> bytes:
    await _limiter.wait()
    params = []
    if start_date:
        params.append(("start_date", start_date.strip()))
    if end_date:
        params.append(("end_date", end_date.strip()))
    async with httpx.AsyncClient(timeout=45.0, follow_redirects=True,
                                 headers={"User-Agent": "Mozilla/5.0 (compatible; "
                                          "tsf-mcp/1.0; RSS reader)",
                                          "Accept": "application/rss+xml, application/xml, text/xml"}) as c:
        r = await c.get(FEED_URL, params=params)
    if r.status_code >= 400:
        raise RuntimeError(f"Feed HTTP {r.status_code} from {FEED_URL}.")
    body = r.content or b""
    head = body[:400].lstrip().lower()
    if not (b"<rss" in head or b"<feed" in head or b"<?xml" in head
            or b"<item" in body[:2000].lower() or b"<entry" in body[:2000].lower()):
        raise RuntimeError("Feed did not return XML (possibly blocked or moved). "
                           "If pointing at truthsocial.com directly, note it is "
                           "Cloudflare-protected; use the trumpstruth.org feed.")
    return body


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower()


def _clean(txt: str | None) -> str:
    if not txt:
        return ""
    t = _TAG.sub(" ", txt)
    t = html.unescape(t)
    return re.sub(r"\s+", " ", t).strip()


def _iso(raw: str | None) -> str | None:
    if not raw:
        return None
    raw = raw.strip()
    try:
        return parsedate_to_datetime(raw).astimezone(timezone.utc).isoformat()
    except Exception:
        pass
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(
            timezone.utc).isoformat()
    except Exception:
        return raw


def _parse_feed(body: bytes) -> list[dict]:
    try:
        root = ET.fromstring(body)
    except ET.ParseError as e:
        raise RuntimeError(f"Could not parse feed XML: {e}")
    posts = []
    for el in root.iter():
        if _local(el.tag) not in ("item", "entry"):
            continue
        text = link = ts = pid = None
        for ch in el:
            ln = _local(ch.tag)
            if ln in ("encoded", "content", "description", "summary"):
                cand = _clean(ch.text or "")
                if cand and (not text or len(cand) > len(text)):
                    text = cand
            elif ln == "title" and not text:
                text = _clean(ch.text or "")
            elif ln == "link":
                link = (ch.get("href") or ch.text or "").strip() or link
            elif ln in ("pubdate", "published", "updated", "date") and not ts:
                ts = _iso(ch.text)
            elif ln in ("guid", "id") and not pid:
                pid = (ch.text or "").strip()
        if not text and not link:
            continue
        posts.append({"id": pid or link, "timestamp": ts,
                      "text": text or "", "url": link})
    posts.sort(key=lambda p: p.get("timestamp") or "", reverse=True)
    return posts


def _tone(text: str) -> dict:
    low = text.lower()
    p = [w for w in PRAISE if w in low]
    a = [w for w in ATTACK if w in low]
    b = [w for w in BUY if w in low]
    if b:
        label = "BUY-signal"
    elif p and not a:
        label = "PRAISE"
    elif a and not p:
        label = "ATTACK"
    elif p and a:
        label = "MIXED"
    else:
        label = "neutral/unclear"
    return {"label": label, "praise_hits": p, "attack_hits": a, "buy_hits": b}


def _tickers(text: str) -> list[str]:
    return sorted({m.group(1).upper() for m in _CASHTAG.finditer(text)})


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def recent_posts(limit: int = 20, start_date: str | None = None,
                       end_date: str | None = None) -> dict:
    """Recent presidential Truth Social posts, newest first (timestamped).

    The Module 9 sequence input and the raw archive feed.

    Args:
        limit: Max posts (default 20).
        start_date: Optional YYYY-MM-DD lower bound.
        end_date: Optional YYYY-MM-DD upper bound.
    Returns:
        Posts with id, timestamp (UTC ISO), text, and url.
    """
    try:
        posts = _parse_feed(await _fetch_feed(start_date, end_date))
    except RuntimeError as e:
        return {"found": False, "note": str(e)}
    if not posts:
        return {"found": False, "note": "No posts in feed for that window."}
    return {"found": True, "count": len(posts[:limit]),
            "source": FEED_URL, "posts": posts[:max(1, limit)],
            "pit_note": "PIT_NONE — snapshot daily; archive retains deleted posts. "
                        "PUBLIC posts only, no MNPI."}


@mcp.tool()
async def scan_endorsements(limit: int = 40, watchlist: str | None = None,
                            start_date: str | None = None,
                            end_date: str | None = None) -> dict:
    """Flag posts that name a ticker/company with praise / attack / "buy" tone.

    The Channel A event trigger and the Module 10 flip layer: a named-ticker
    praise/attack/"buy" post is the same-day abnormal-return event-study setup.

    Args:
        limit: Max recent posts to scan (default 40).
        watchlist: Optional comma list of tickers/company names to match
                   (e.g. "AAPL, Boeing, Apple, NVDA"). Cashtags ($XXX) are always
                   detected.
        start_date: Optional YYYY-MM-DD lower bound.
        end_date: Optional YYYY-MM-DD upper bound.
    Returns:
        Posts that mention a ticker/watchlist name, each with detected names and
        an indicative tone.
    """
    try:
        posts = _parse_feed(await _fetch_feed(start_date, end_date))
    except RuntimeError as e:
        return {"found": False, "note": str(e)}
    wl = [w.strip() for w in watchlist.split(",")] if watchlist else []
    wl = [w for w in wl if w]
    flagged = []
    for post in posts[:max(1, limit)]:
        text = post["text"]
        tickers = _tickers(text)
        low = text.lower()
        wl_hits = sorted({w for w in wl if w.lower() in low})
        if not tickers and not wl_hits:
            continue
        tone = _tone(text)
        flagged.append({
            "timestamp": post["timestamp"], "url": post["url"],
            "tickers": tickers, "watchlist_hits": wl_hits,
            "tone": tone["label"],
            "tone_signals": {k: v for k, v in tone.items() if k != "label" and v},
            "text": text[:500],
        })
    return {
        "found": bool(flagged), "scanned": len(posts[:limit]),
        "flagged_count": len(flagged), "flagged": flagged,
        "note": "Tone is a keyword heuristic — confirm by reading the post. "
                "A named-ticker praise/attack/buy post = Channel A same-day "
                "event-study trigger; praise<->attack flips = Module 10. "
                "PUBLIC posts only, no MNPI.",
        "tip": "Pass your Targets-Map names via watchlist to catch company "
               "mentions without a cashtag.",
    }


@mcp.tool()
async def search_posts(contains: str, limit: int = 40,
                       start_date: str | None = None,
                       end_date: str | None = None) -> dict:
    """Filter presidential posts by keyword.

    Args:
        contains: Substring to match (case-insensitive), e.g. a company, country,
                  "tariff", or "buy".
        limit: Max matching posts to return (default 40).
        start_date: Optional YYYY-MM-DD lower bound.
        end_date: Optional YYYY-MM-DD upper bound.
    Returns:
        Matching posts newest first, with an indicative tone each.
    """
    try:
        posts = _parse_feed(await _fetch_feed(start_date, end_date))
    except RuntimeError as e:
        return {"contains": contains, "found": False, "note": str(e)}
    c = contains.lower().strip()
    hits = []
    for post in posts:
        if c in post["text"].lower():
            hits.append({"timestamp": post["timestamp"], "url": post["url"],
                         "tone": _tone(post["text"])["label"],
                         "tickers": _tickers(post["text"]),
                         "text": post["text"][:500]})
        if len(hits) >= max(1, limit):
            break
    if not hits:
        return {"contains": contains, "found": False,
                "note": f"No recent posts contain '{contains}'."}
    return {"contains": contains, "found": True, "match_count": len(hits),
            "posts": hits, "note": "PUBLIC posts only, no MNPI."}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[truth-social] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | feed={FEED_URL} | "
          f"no_key | transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
