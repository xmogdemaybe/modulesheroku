# -*- coding: utf-8 -*-
# requires: aiohttp
# FumoQoder — random Touhou fumo autoposter for Hikka / Heroku.
#
# Sources (all fetched together and mixed, unless a single one is requested):
#   Safebooru / Konachan             -> boorus (safe-only)
#   Reddit (r/Fumofumo)              -> toggleable source; listing via public archives
#                                       (Arctic Shift / PullPush), since Reddit itself
#                                       blocks datacenter & RU IPs outright (.fumoredditmode)
#
# Commands:
#   .fumo on|off                 toggle autoposting
#   .fumotarget [chat]           set target (arg / reply / current chat)
#   .fumointerval 30m|2h|90      set interval (minutes by default), 1m..7d
#   .fumocount <1-10>            how many pictures to send at once (album)
#   .fumocaption <text>          custom caption text (placeholders allowed)
#   .fumometa on|off             toggle auto metadata footer in caption
#   .fumotags [source] [tags]    per-source search tags (show if no args)
#   .fumoexclude <tags>          global minus-tag blacklist for boorus
#   .fumokonachan net|com        konachan.net (safe) / konachan.com (R-18, filtered)
#   .fumoreddit on|off           toggle the Reddit source
#   .fumoredditmedia pics|videos|all   what to fetch from Reddit (videos need
#                                       ffmpeg installed to restore their sound)
#   .fumoredditmode auto|arctic|pullpush   which Reddit archive to list from
#   .fumosub <subreddit>         set subreddit (default Fumofumo)
#   .fumoschedule on|off         use Telegram scheduled messages for autoposting
#   .fumotime 07:00|off          wall-clock publish time for scheduled posts (local)
#   .fumonum [N]                 post counter (#N in caption); set your own number
#   .fumopriority [source|off]   prefer one source in mix (weighted random)
#   .fumotest [source] [count]   post fumo now (optionally from one source)
#   .fumoreset                   clear sent-images history (settings are kept)
#   .fumostatus                  show all settings + enabled sources
#   .fumohelp                    command list with examples
#
# Caption placeholders: {source} {post} {url} {tags} {id} {num} {date} {time}

import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import shutil
import tempfile
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from io import BytesIO
from typing import Any, Optional

import aiohttp

from telethon.errors import (
    ChatAdminRequiredError,
    ChatWriteForbiddenError,
    FloodWaitError,
)

try:
    from telethon.tl.functions.messages import GetScheduledHistoryRequest
except ImportError:  # very old forks
    GetScheduledHistoryRequest = None

from telethon import utils as tl_utils

from .. import loader, utils

logger = logging.getLogger(__name__)

MAX_HISTORY = 2500
PAGE_BOUNDS_TTL = 6 * 3600
PRIORITY_WEIGHT = 5
MAX_IMAGE_SIZE = 20 * 1024 * 1024
MAX_VIDEO_SIZE = 50 * 1024 * 1024
MIN_INTERVAL = 60
MAX_INTERVAL = 7 * 24 * 3600
DEFAULT_INTERVAL = 3600
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) FumoQoder/1.2"

SAFE_EXTS = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
    ".gif": "image/gif",
}
EXT_MIME = {**SAFE_EXTS, ".mp4": "video/mp4"}
MAX_COUNT = 10
# Telegram rejects photos larger than 10 MB (UploadPhoto); such images are sent
# as documents instead. Albums also can't mix photos with stickers (.webp) or
# GIFs, so only these extensions are eligible for a multi-file album.
MAX_PHOTO_SIZE = 10 * 1024 * 1024
PHOTO_EXTS = {".jpg", ".png"}
ALBUM_OK_EXTS = {".jpg", ".png", ".mp4"}
CAPTION_LIMIT = 1024

# Sensible per-source defaults (Safebooru uses fumo_(doll); Konachan needs a
# broader tag). Override any of them with: .fumotags <source> <tags>
DEFAULT_TAGS = {
    "safebooru": "fumo_(doll)",
    "konachan": "touhou doll",
}
BOORU_SOURCES = ("safebooru", "konachan")
DEFAULT_SUBREDDIT = "Fumofumo"
SOURCE_MAP = {
    "safebooru": "_src_safebooru",
    "konachan": "_src_konachan",
    "reddit": "_src_reddit",
}
_PLACEHOLDER_RE = re.compile(r"\{(?:source|post|url|tags|id|num|date|time)\}")


class _NonRetryableDownloadError(RuntimeError):
    """Ошибка скачивания, которую бессмысленно повторять."""


@loader.tds
class FumoQoder(loader.Module):
    """Random Touhou fumo autoposter (Safebooru / Konachan / Reddit, mixed)"""

    strings = {"name": "FumoQoder"}

    async def client_ready(self, client, db):
        self.client = client
        self.db = db
        self._session: Optional[aiohttp.ClientSession] = None
        self._stopping = False
        self._inflight: set = set()
        self._inflight_hashes: set = set()
        self._page_bounds: dict = {}
        self._source_status: dict = {}
        # On a fresh install last_post_ts is 0; anchor to now so enabling autopost
        # doesn't instantly fire a post before the user has set a target.
        last_ts = self._state_get("last_post_ts", 0.0) or time.time()
        if self._get("schedule_mode", False):
            # Check Telegram's real queue on the first tick (it won't double-post:
            # _tick_schedule no-ops while a future post is already queued).
            self._next_post = 0
        else:
            self._next_post = last_ts + self._get("interval", DEFAULT_INTERVAL)
        self._task = asyncio.create_task(self._loop())

    async def on_unload(self):
        self._stopping = True
        task = getattr(self, "_task", None)
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        session = getattr(self, "_session", None)
        if session:
            await session.close()

    # ---------- db ----------

    def _get(self, key: str, default: Any = None) -> Any:
        return self.db.get(self.strings["name"], key, default)

    def _set(self, key: str, value: Any):
        self.db.set(self.strings["name"], key, value)

    def _seen_data(self) -> tuple[list, list]:
        seen = self._get("seen", None)
        # Мигрируем legacy-ключ только при отсутствии seen, чтобы пустой seen не откатывался.
        if seen is None:
            legacy = list(dict.fromkeys(i for i in (self._get("history", []) or []) if i))
            return legacy[-MAX_HISTORY:], []
        if not isinstance(seen, dict):
            return [], []
        ids = list(dict.fromkeys(i for i in (seen.get("ids") or []) if i))[-MAX_HISTORY:]
        hashes = list(dict.fromkeys(h for h in (seen.get("md5") or []) if h))[-MAX_HISTORY:]
        return ids, hashes

    def _post_state(self) -> dict:
        raw = self._get("post_state", None)
        return dict(raw) if isinstance(raw, dict) else {}

    def _state_get(self, key: str, default: Any = None) -> Any:
        state = self._post_state()
        if key in state:
            return state[key]
        return self._get(key, default)

    def _state_update(self, **updates):
        state = self._post_state()
        state.update(updates)
        self._set("post_state", state)

    # ---------- http ----------

    async def _http(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=30),
                headers={"User-Agent": USER_AGENT},
            )
        return self._session

    async def _json(self, url: str, params: dict, headers: Optional[dict] = None) -> Any:
        session = await self._http()
        async with session.get(url, params=params, headers=headers) as resp:
            resp.raise_for_status()
            # Boorus return HTTP 200 with an EMPTY body (not "[]") when a page is
            # out of range; json.loads("") would raise and kill the whole source,
            # so treat a blank response as an empty result.
            raw = await resp.text()
            return json.loads(raw) if raw.strip() else []

    # ---------- tag config ----------

    def _tags_for(self, source: str) -> str:
        return (self._get(f"tags_{source}", DEFAULT_TAGS.get(source, "fumo")) or "").strip()

    def _exclude(self) -> str:
        return (self._get("exclude", "") or "").strip()

    def _booru_tags(self, source: str) -> str:
        """Теги поиска; исключения Konachan применяются после получения ответа."""
        parts = [self._tags_for(source)]
        if source != "konachan":
            for t in self._exclude().split():
                parts.append(t if t.startswith("-") else f"-{t}")
        return " ".join(p for p in parts if p)

    # ---------- pagination helpers ----------

    @staticmethod
    def _pick_pages(first: int, last: int, limit: int = 4) -> list:
        """Случайные уникальные страницы и первая страница в конце как fallback."""
        if last <= first:
            return [first]
        others = list(range(first + 1, last + 1))
        pages = random.sample(others, min(limit - 1, len(others)))
        pages.append(first)
        return pages

    async def _dapi(self, url: str, tags: str, pid: int) -> list:
        params = {
            "page": "dapi", "s": "post", "q": "index", "json": "1",
            "limit": "100", "tags": tags, "pid": str(pid),
        }
        payload = await self._json(url, params)
        if isinstance(payload, dict):
            payload = payload.get("post", [])
        return payload if isinstance(payload, list) else []

    async def _moebooru(self, url: str, tags: str, page: int) -> list:
        payload = await self._json(url, {"limit": "100", "tags": tags, "page": str(page)})
        return payload if isinstance(payload, list) else []

    # ---------- sources (each returns canonical post dicts) ----------

    async def _src_safebooru(self, is_eligible=None, need: int = 15) -> list:
        tags = self._booru_tags("safebooru")
        check = is_eligible or (lambda _: True)
        bounds = getattr(self, "_page_bounds", None)
        if bounds is None:
            self._page_bounds = bounds = {}
        cache_key = ("safebooru", tags)
        max_pid, exp = bounds.get(cache_key, (None, 0.0))
        now = time.time()
        if max_pid is None or now >= exp:
            max_pid = 20
            probe_ok = False
            try:
                session = await self._http()
                async with session.get(
                    "https://safebooru.org/index.php",
                    params={
                        "page": "dapi", "s": "post", "q": "index",
                        "limit": "1", "pid": "0", "tags": tags,
                    },
                ) as resp:
                    resp.raise_for_status()
                    text = await resp.text()
                m = re.search(r'count="(\d+)"', text)
                if m:
                    total = int(m.group(1))
                    max_pid = min(100, max(0, (total - 1) // 100))
                    probe_ok = True
            except Exception as exc:
                logger.warning("[FumoQoder] safebooru count probe failed: %r", exc)
            exp = now + (PAGE_BOUNDS_TTL if probe_ok else 300)
            bounds[cache_key] = (max_pid, exp)

        collected, seen_ids = [], set()
        eligible_count = 0
        for pid in self._pick_pages(0, max_pid, 4):
            if pid > max_pid:
                continue
            raw = await self._dapi("https://safebooru.org/index.php", tags, pid)
            if not raw:
                max_pid = max(0, min(max_pid, pid - 1))
                bounds[cache_key] = (max_pid, exp)
                continue
            for p in raw:
                if not isinstance(p, dict):
                    continue
                raw_id = p.get("id")
                if raw_id in (None, ""):
                    continue
                url = p.get("file_url") or ""
                if url.startswith("//"):
                    url = "https:" + url
                elif url.startswith("/"):
                    url = "https://safebooru.org" + url
                if not url and p.get("directory") and p.get("image"):
                    url = f"https://safebooru.org/images/{p['directory']}/{p['image']}"
                if not url:
                    continue
                pid_str = f"sb_{raw_id}"
                if pid_str in seen_ids:
                    continue
                seen_ids.add(pid_str)
                post = {
                    "id": pid_str, "url": url, "src": "Safebooru", "src_key": "safebooru",
                    "post_url": f"https://safebooru.org/index.php?page=post&s=view&id={raw_id}",
                    "tags": " ".join(html.unescape(p.get("tags") or "").split()[:8]),
                    "width": p.get("width"), "height": p.get("height"),
                }
                md5 = (p.get("hash") or "").strip().lower()
                if md5:
                    post["md5"] = md5
                collected.append(post)
                if check(post):
                    eligible_count += 1
            if eligible_count >= need:
                break
        return collected

    async def _src_konachan(self, is_eligible=None, need: int = 15) -> list:
        # konachan.net = safe-only mirror, konachan.com = R-18 (filtered by rating).
        domain = self._get("konachan_domain", "konachan.net") or "konachan.net"
        tags = self._tags_for("konachan")
        if domain != "konachan.net":
            tags = f"{tags} rating:safe".strip()
        excluded = {t.lstrip("-").lower() for t in self._exclude().split() if t.lstrip("-")}
        check = is_eligible or (lambda _: True)
        bounds = getattr(self, "_page_bounds", None)
        if bounds is None:
            self._page_bounds = bounds = {}
        cache_key = ("konachan", domain, tags)
        max_page, exp = bounds.get(cache_key, (None, 0.0))
        now = time.time()
        if max_page is None or now >= exp:
            max_page = 15
            exp = now + PAGE_BOUNDS_TTL
            bounds[cache_key] = (max_page, exp)

        collected, seen_ids = [], set()
        eligible_count = 0
        for page in self._pick_pages(1, max_page, 4):
            if page > max_page:
                continue
            raw = await self._moebooru(f"https://{domain}/post.json", tags, page)
            if not raw:
                max_page = max(1, min(max_page, page - 1))
                bounds[cache_key] = (max_page, exp)
                continue
            for p in raw:
                if not isinstance(p, dict) or not p.get("file_url"):
                    continue
                raw_id = p.get("id")
                if raw_id in (None, ""):
                    continue
                if domain != "konachan.net" and p.get("rating") != "s":
                    continue
                post_tags_list = html.unescape(p.get("tags") or "").split()
                post_tags = {t.lower() for t in post_tags_list}
                if excluded.intersection(post_tags):
                    continue
                url = p["file_url"]
                if url.startswith("//"):
                    url = "https:" + url
                elif url.startswith("/"):
                    url = f"https://{domain}" + url
                pid_str = f"kn_{raw_id}"
                if pid_str in seen_ids:
                    continue
                seen_ids.add(pid_str)
                post = {
                    "id": pid_str, "url": url, "src": "Konachan", "src_key": "konachan",
                    "post_url": f"https://{domain}/post/show/{raw_id}",
                    "tags": " ".join(post_tags_list[:8]),
                    "width": p.get("width"), "height": p.get("height"),
                }
                md5 = (p.get("md5") or "").strip().lower()
                if md5:
                    post["md5"] = md5
                collected.append(post)
                if check(post):
                    eligible_count += 1
            if eligible_count >= need:
                break
        return collected

    def _reddit_parse(self, items: list, sub: str) -> list:
        """Общий разбор записей Reddit из Arctic Shift / PullPush."""
        media = self._get("reddit_media", "pics")
        posts = []
        for d in items:
            if not isinstance(d, dict):
                continue
            raw_id = d.get("id")
            if raw_id in (None, ""):
                continue
            # Never leak 18+ posts: the module is safe-only by design, and the user
            # can point .fumosub at any subreddit.
            if d.get("over_18"):
                continue
            raw_img = html.unescape(d.get("url_overridden_by_dest") or d.get("url") or "")
            rv = (d.get("secure_media") or {}).get("reddit_video") or {}
            video = html.unescape(rv.get("fallback_url") or "")
            is_video = bool(video) and media in ("videos", "all")
            candidates = []
            if is_video:
                candidates = [("", video)]
            elif d.get("is_gallery") and media != "videos":
                metadata = d.get("media_metadata") or {}
                if isinstance(metadata, dict):
                    for media_id, meta in metadata.items():
                        if not isinstance(meta, dict):
                            continue
                        source = meta.get("s") or {}
                        if not isinstance(source, dict):
                            continue
                        gallery_url = html.unescape(source.get("u") or "")
                        if self._ext(gallery_url):
                            candidates.append((f"_{media_id}", gallery_url))
            if not candidates:
                candidates = [("", raw_img)]
            for suffix, img in candidates:
                ext = self._ext(img)
                if not ext:
                    continue
                if media == "pics" and (video or ext == ".mp4"):
                    continue
                if media == "videos" and not is_video:
                    continue
                item = {
                    "id": f"rd_{raw_id}{suffix}", "url": img, "src": "Reddit", "src_key": "reddit",
                    "post_url": "https://reddit.com" + (d.get("permalink") or ""),
                    "tags": f"r/{sub}",
                }
                if is_video:
                    # Reddit serves video and audio as SEPARATE DASH tracks, so the
                    # plain fallback_url is muted. Keep the muxable stream URLs; _send
                    # merges them with ffmpeg to get the sound back.
                    item["video_dash"] = html.unescape(rv.get("dash_url") or "")
                    item["video_hls"] = html.unescape(rv.get("hls_url") or "")
                posts.append(item)
        return posts

    async def _src_reddit_arctic(self, sub: str, is_eligible=None, need: int = 4) -> list:
        """Arctic Shift (arctic-shift.photon-reddit.com): a third-party Reddit archive.

        Reddit blocks its own listing endpoints (.json/.rss/old) by IP reputation in
        some networks, but this archive is a different host, and the image CDN
        (i.redd.it) is not blocked at all — so listing via archive + download via
        CDN works where direct Reddit does not. Data is newest-first, slightly delayed.
        """
        check = is_eligible or (lambda _: True)
        params = {"subreddit": sub, "limit": "100", "sort": "desc"}
        now = int(time.time())
        params["before"] = str(random.randint(now - 2 * 365 * 24 * 3600, now))
        payload = await self._json(
            "https://arctic-shift.photon-reddit.com/api/posts/search",
            params,
            headers={"User-Agent": USER_AGENT},
        )
        items = payload.get("data", []) if isinstance(payload, dict) else []
        posts = self._reddit_parse(items, sub)
        if sum(1 for p in posts if check(p)) >= need:
            return posts
        params.pop("before")
        try:
            payload = await self._json(
                "https://arctic-shift.photon-reddit.com/api/posts/search",
                params,
                headers={"User-Agent": USER_AGENT},
            )
        except Exception as exc:
            if any(check(p) for p in posts):
                logger.warning("[FumoQoder] arctic fallback fetch failed (%r), using partial results", exc)
                return posts
            raise
        items = payload.get("data", []) if isinstance(payload, dict) else []
        by_id = {p["id"]: p for p in posts}
        for p in self._reddit_parse(items, sub):
            by_id.setdefault(p["id"], p)
        return list(by_id.values())

    async def _src_reddit_pullpush(self, sub: str, is_eligible=None, need: int = 4) -> list:
        """PullPush (api.pullpush.io): the Pushshift successor, a second Reddit archive.

        Kept as redundancy next to Arctic Shift — different host/operator, so when one
        archive is down or rate-limited the other usually still answers. Like Arctic it
        serves i.redd.it image URLs, which aren't IP-blocked the way reddit.com is.
        """
        check = is_eligible or (lambda _: True)
        params = {"subreddit": sub, "size": "100", "sort": "desc"}
        now = int(time.time())
        params["before"] = str(random.randint(now - 2 * 365 * 24 * 3600, now))
        payload = await self._json(
            "https://api.pullpush.io/reddit/search/submission/",
            params,
            headers={"User-Agent": USER_AGENT},
        )
        items = payload.get("data", []) if isinstance(payload, dict) else []
        posts = self._reddit_parse(items, sub)
        if sum(1 for p in posts if check(p)) >= need:
            return posts
        params.pop("before")
        try:
            payload = await self._json(
                "https://api.pullpush.io/reddit/search/submission/",
                params,
                headers={"User-Agent": USER_AGENT},
            )
        except Exception as exc:
            if any(check(p) for p in posts):
                logger.warning("[FumoQoder] pullpush fallback fetch failed (%r), using partial results", exc)
                return posts
            raise
        items = payload.get("data", []) if isinstance(payload, dict) else []
        by_id = {p["id"]: p for p in posts}
        for p in self._reddit_parse(items, sub):
            by_id.setdefault(p["id"], p)
        return list(by_id.values())

    def _reddit_mode(self) -> str:
        """Effective reddit listing mode; legacy 'json' (direct Reddit) maps to auto."""
        mode = self._get("reddit_mode", "auto")
        return mode if mode in ("auto", "arctic", "pullpush") else "auto"

    async def _src_reddit(self, is_eligible=None, need: int = 4) -> list:
        """List Reddit posts from a public archive (Reddit itself is IP-blocked)."""
        sub = self._get("subreddit", DEFAULT_SUBREDDIT) or DEFAULT_SUBREDDIT
        mode = self._reddit_mode()
        status = getattr(self, "_source_status", None)
        if status is None:
            self._source_status = status = {}
        if is_eligible is None:
            history_ids = set(self._seen_data()[0])
            check = lambda p: p.get("id") not in history_ids
        else:
            check = is_eligible

        if mode == "pullpush":
            try:
                posts = await self._src_reddit_pullpush(sub, is_eligible=check, need=need)
            except Exception as exc:
                status["reddit/pullpush"] = type(exc).__name__
                raise
            eligible = [p for p in posts if check(p)]
            status["reddit/pullpush"] = f"ok ({len(eligible)} fresh)" if eligible else "0 fresh"
            return eligible
        if mode == "arctic":
            try:
                posts = await self._src_reddit_arctic(sub, is_eligible=check, need=need)
            except Exception as exc:
                status["reddit/arctic"] = type(exc).__name__
                raise
            eligible = [p for p in posts if check(p)]
            status["reddit/arctic"] = f"ok ({len(eligible)} fresh)" if eligible else "0 fresh"
            return eligible

        # auto: Arctic first (proven reliable), PullPush as the backup.
        try:
            posts = await self._src_reddit_arctic(sub, is_eligible=check, need=need)
        except Exception as exc:
            logger.warning("[FumoQoder] arctic failed (%r), trying PullPush", exc)
            status["reddit/arctic"] = type(exc).__name__
            eligible = []
        else:
            eligible = [p for p in posts if check(p)]
            status["reddit/arctic"] = f"ok ({len(eligible)} fresh)" if eligible else "0 fresh"
        if eligible:
            return eligible
        try:
            posts = await self._src_reddit_pullpush(sub, is_eligible=check, need=need)
        except Exception as exc:
            status["reddit/pullpush"] = type(exc).__name__
            raise
        eligible = [p for p in posts if check(p)]
        status["reddit/pullpush"] = f"ok ({len(eligible)} fresh)" if eligible else "0 fresh"
        return eligible

    # ---------- fetch ----------

    @staticmethod
    def _ext(url: str) -> Optional[str]:
        clean = (url or "").lower().split("?", 1)[0]
        for ext in EXT_MIME:
            if clean.endswith(ext):
                return ".jpg" if ext == ".jpeg" else ext
        return None

    def _source_by_name(self, name: str):
        return getattr(self, SOURCE_MAP[name.lower()])

    def _active_sources(self) -> list:
        """Boorus plus the optional Reddit source; all are fetched and mixed."""
        sources = [self._src_safebooru, self._src_konachan]
        if self._get("reddit", True):
            sources.append(self._src_reddit)
        return sources

    @staticmethod
    def _photo_dims_ok(post: dict) -> bool:
        """Проверка пропорций и суммы сторон под лимиты Telegram Photo."""
        try:
            w = int(post.get("width"))
            h = int(post.get("height"))
        except (TypeError, ValueError):
            return True
        if w <= 0 or h <= 0:
            return True
        if w + h > 10000:
            return False
        if max(w, h) / min(w, h) > 20:
            return False
        return True

    async def _pick_posts(self, count: int = 1, source: Optional[str] = None) -> tuple:
        """Вернуть (slots, reserves_by_src, all_ids, all_hashes, history_hashes)."""
        count = max(1, int(count))
        hist_ids_list, hist_hashes_list = self._seen_data()
        history_ids = set(hist_ids_list)
        history_hashes = set(hist_hashes_list)
        self._inflight = getattr(self, "_inflight", set())
        self._inflight_hashes = getattr(self, "_inflight_hashes", set())
        status = getattr(self, "_source_status", None)
        if status is None:
            self._source_status = status = {}
        errors = []
        sources = [self._source_by_name(source)] if source else self._active_sources()

        allowed = ALBUM_OK_EXTS if count > 1 else set(EXT_MIME)
        ffmpeg = self._ffmpeg()

        def is_eligible(p: dict) -> bool:
            if not isinstance(p, dict):
                return False
            ext = self._ext(p.get("url") or "")
            pid = p.get("id")
            if not ext or ext not in allowed or not pid:
                return False
            if ext == ".mp4" and not ffmpeg:
                return False
            if pid in history_ids or pid in self._inflight:
                return False
            md5 = (p.get("md5") or "").strip().lower()
            if md5 and (md5 in history_hashes or md5 in self._inflight_hashes):
                return False
            if count > 1 and ext in PHOTO_EXTS and not self._photo_dims_ok(p):
                return False
            return True

        # Fetch all sources in parallel; a failing one is skipped, not fatal.
        results = await asyncio.gather(
            *[
                src(
                    is_eligible=is_eligible,
                    need=max(count * 2, 4) if src.__name__ == "_src_reddit" else max(count * 3, 15),
                )
                for src in sources
            ],
            return_exceptions=True,
        )
        # {src_name: [candidates]} — все отфильтрованные кандидаты по источникам
        src_pools: dict[str, list] = {}
        for src, res in zip(sources, results):
            name = src.__name__.replace("_src_", "", 1)
            if isinstance(res, BaseException):
                if isinstance(res, asyncio.CancelledError):
                    raise res
                errors.append(f"{name}:{type(res).__name__}")
                status[name] = type(res).__name__
                logger.warning("[FumoQoder] source %s failed: %r", name, res)
                continue
            candidates, seen, seen_hashes = [], set(), set()
            for p in res:
                if not is_eligible(p):
                    continue
                pid = p["id"]
                md5 = (p.get("md5") or "").strip().lower()
                if pid in seen or (md5 and md5 in seen_hashes):
                    continue
                seen.add(pid)
                if md5:
                    seen_hashes.add(md5)
                    p["md5"] = md5
                p["ext"] = self._ext(p.get("url") or "")
                p.setdefault("src_key", name)
                candidates.append(p)
            random.shuffle(candidates)
            if candidates:
                src_pools[name] = candidates
                status[name] = f"ok ({len(candidates)} fresh)"
            else:
                status[name] = "0 fresh"

        if not src_pools:
            errors.append("no-fresh")
            raise RuntimeError("all sources failed: " + ", ".join(errors) if errors else "no fumo found")

        pool_names = list(src_pools.keys())
        random.shuffle(pool_names)
        slots: list[dict] = []
        # Курсор для каждого пула: сколько из него уже взяли в основные слоты.
        cursors = {n: 0 for n in pool_names}
        all_ids: set = set()
        all_hashes: set = set()

        def take_from_pool(name: str):
            pool = src_pools[name]
            while cursors[name] < len(pool):
                cand = pool[cursors[name]]
                cursors[name] += 1
                h = cand.get("md5") or ""
                if h and h in self._inflight_hashes:
                    continue
                return cand
            return None

        def reserve_post(post: dict):
            pid = post["id"]
            self._inflight.add(pid)
            all_ids.add(pid)
            h = post.get("md5") or ""
            if h:
                self._inflight_hashes.add(h)
                all_hashes.add(h)

        priority = "" if source else (self._get("priority", "") or "").strip().lower()
        if priority and priority in src_pools and len(src_pools) > 1:
            while len(slots) < count:
                avail = [n for n in pool_names if cursors[n] < len(src_pools[n])]
                if not avail:
                    break
                weights = [PRIORITY_WEIGHT if n == priority else 1 for n in avail]
                name = random.choices(avail, weights=weights, k=1)[0]
                post = take_from_pool(name)
                if post is None:
                    continue
                reserve_post(post)
                slots.append(post)
        else:
            rr = 0
            while len(slots) < count:
                progressed = False
                for _ in range(len(pool_names)):
                    name = pool_names[rr % len(pool_names)]
                    rr += 1
                    post = take_from_pool(name)
                    if post is None:
                        continue
                    reserve_post(post)
                    slots.append(post)
                    progressed = True
                    if len(slots) >= count:
                        break
                if not progressed:
                    break

        if not slots:
            errors.append("no-fresh")
            raise RuntimeError("all sources failed: " + ", ".join(errors) if errors else "no fumo found")

        # Резервы по источникам — остатки пулов, которые не попали в основные слоты.
        reserves_by_src: dict[str, list] = {}
        reserve_limit = count * 2
        for name, pool in src_pools.items():
            idx = cursors.get(name, 0)
            extras = []
            while idx < len(pool) and len(extras) < reserve_limit:
                p = pool[idx]
                idx += 1
                pid = p["id"]
                h = p.get("md5") or ""
                if pid in all_ids or (h and h in self._inflight_hashes):
                    continue
                reserve_post(p)
                extras.append(p)
            if extras:
                reserves_by_src[name] = extras

        return slots, reserves_by_src, all_ids, all_hashes, history_hashes

    def _commit_history(self, ids: list, hashes: Optional[list] = None):
        """Persist sent-post ids and md5 hashes in a single db write."""
        new_ids = [i for i in ids if i]
        new_hashes = [h for h in (hashes or ()) if h]
        if not new_ids and not new_hashes:
            return
        cur_ids, cur_hashes = self._seen_data()
        merged_ids = list(dict.fromkeys([*cur_ids, *new_ids]))[-MAX_HISTORY:]
        merged_hashes = list(dict.fromkeys([*cur_hashes, *new_hashes]))[-MAX_HISTORY:]
        self._set("seen", {"ids": merged_ids, "md5": merged_hashes})

    async def _download(self, url: str, max_size: int = MAX_IMAGE_SIZE) -> bytes:
        session = await self._http()
        async with session.get(url, headers={
            "User-Agent": USER_AGENT,
            "Referer": "/".join(url.split("/")[:3]) + "/",
        }) as resp:
            resp.raise_for_status()
            # Bail out before pulling megabytes we're going to discard anyway
            # (e.g. an oversized photo that can't go into an album).
            if resp.content_length and resp.content_length > max_size:
                raise _NonRetryableDownloadError(f"image > {max_size // (1024 * 1024)}MB")
            data = bytearray()
            async for chunk in resp.content.iter_chunked(64 * 1024):
                data.extend(chunk)
                if len(data) > max_size:
                    raise _NonRetryableDownloadError(f"image > {max_size // (1024 * 1024)}MB")
        if not data:
            raise _NonRetryableDownloadError("empty response")
        return bytes(data)

    def _ffmpeg(self) -> str:
        """Absolute path to ffmpeg, or "" when it's not installed / not on PATH.

        Not cached: on Termux $PREFIX/bin is already on the running process's PATH,
        so a freshly installed ffmpeg is picked up without restarting the userbot.
        """
        return shutil.which("ffmpeg") or ""

    @staticmethod
    async def _kill(proc):
        """Terminate a subprocess and reap it, so a timed-out ffmpeg leaves no zombie."""
        if not proc or proc.returncode is not None:
            return
        try:
            proc.kill()
        except ProcessLookupError:
            return
        try:
            await proc.wait()
        except Exception:
            pass

    @staticmethod
    def _read_file_bytes(path: str) -> bytes:
        with open(path, "rb") as fh:
            return fh.read()

    async def _mux_video(self, post: dict) -> Optional[bytes]:
        """Fetch a Reddit video WITH audio by muxing its DASH (or HLS) stream.

        Reddit splits video and audio into separate tracks, so the direct link is
        silent; ffmpeg merges them into one .mp4. Returns None when ffmpeg is
        missing or every stream fails, so the caller can skip the post instead of
        sending a muted video.
        """
        ff = self._ffmpeg()
        if not ff:
            return None
        streams = [u for u in (post.get("video_dash"), post.get("video_hls")) if u]
        if not streams:
            return None
        tmp = tempfile.NamedTemporaryFile(suffix=".mp4", delete=False)
        tmp.close()
        try:
            for src in streams:
                if urllib.parse.urlparse(src).scheme not in ("http", "https"):
                    continue
                cmd = [
                    ff, "-y",
                    "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
                    "-user_agent", USER_AGENT,
                    "-i", src,
                    "-c", "copy", "-movflags", "+faststart",
                    tmp.name,
                ]
                proc = None
                try:
                    proc = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    _, err = await asyncio.wait_for(proc.communicate(), timeout=120)
                except asyncio.TimeoutError:
                    logger.warning("[FumoQoder] ffmpeg timed out for %s", post.get("id"))
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("[FumoQoder] ffmpeg failed for %s: %r", post.get("id"), exc)
                    continue
                finally:
                    await self._kill(proc)
                if proc.returncode != 0:
                    logger.warning(
                        "[FumoQoder] ffmpeg rc=%s for %s: %s",
                        proc.returncode, post.get("id"), (err or b"")[-300:],
                    )
                    continue
                try:
                    fsize = os.path.getsize(tmp.name)
                except OSError:
                    continue
                if fsize == 0:
                    continue
                if fsize > MAX_VIDEO_SIZE:
                    logger.info("[FumoQoder] muxed video > %dMB, skipping", MAX_VIDEO_SIZE // (1024 * 1024))
                    return None
                data = await asyncio.to_thread(self._read_file_bytes, tmp.name)
                if not data:
                    continue
                return data
            return None
        finally:
            try:
                os.remove(tmp.name)
            except OSError:
                pass

    # Статусы HTTP, которые не имеет смысла ретраить: ресурс мёртв навсегда.
    _DEAD_STATUSES = frozenset((403, 404, 410))

    async def _send(self, entity, source: Optional[str] = None, count: Optional[int] = None,
                    schedule: Optional[float] = None, is_test: bool = False) -> list:
        if count is None:
            count = self._get("count", 1)
        count = max(1, min(MAX_COUNT, int(count or 1)))
        slots, reserves_by_src, all_reserved, all_hashes, history_hashes = await self._pick_posts(count, source)
        files, sent, sizes = [], [], []
        failed_ids: set = set()
        used_ids: set = set()
        batch_hashes: set = set()

        try:
            # Albums can't mix photos with stickers (.webp) or GIFs — keep only the
            # Telegram-safe set for multi-file sends.
            album = count > 1
            if album:
                slots = [p for p in slots if p["ext"] in ALBUM_OK_EXTS]
                album = len(slots) > 1

            last_err = None
            for slot_post in slots:
                # Очередь: основной пост, потом запасные из того же источника,
                # и только в конце — из остальных.
                src_key = slot_post["src_key"]
                candidates = [slot_post]
                candidates.extend(reserves_by_src.get(src_key, []))
                for other_src, other_reserves in reserves_by_src.items():
                    if other_src != src_key:
                        candidates.extend(other_reserves)

                for post in candidates:
                    pid = post["id"]
                    if pid in failed_ids or pid in used_ids:
                        continue
                    data = None
                    if post.get("video_dash") or post.get("video_hls"):
                        try:
                            data = await self._mux_video(post)
                        except Exception as exc:
                            last_err = exc
                            logger.warning("[FumoQoder] mux failed for %s: %r", pid, exc)
                            failed_ids.add(pid)
                            continue
                        if data is None:
                            last_err = RuntimeError("video skipped: ffmpeg missing or mux failed")
                            logger.info("[FumoQoder] skipping video %s: no ffmpeg / mux failed", pid)
                            failed_ids.add(pid)
                            continue
                    else:
                        cap = MAX_PHOTO_SIZE if (album and post["ext"] in PHOTO_EXTS) else MAX_IMAGE_SIZE
                        for attempt in range(3):
                            try:
                                data = await self._download(post["url"], max_size=cap)
                                break
                            except _NonRetryableDownloadError as exc:
                                last_err = exc
                                logger.info("[FumoQoder] download %s skipped: %s", post["url"], exc)
                                break
                            except aiohttp.ClientResponseError as exc:
                                last_err = exc
                                logger.warning("[FumoQoder] download %s: HTTP %s", post["url"], exc.status)
                                if exc.status in self._DEAD_STATUSES:
                                    # мёртвая ссылка — ретраить бессмысленно
                                    break
                            except Exception as exc:
                                last_err = exc
                                logger.warning("[FumoQoder] download failed for %s: %r", post["url"], exc)
                            if attempt < 2:
                                await asyncio.sleep(0.5 * (attempt + 1))
                    if data is None:
                        failed_ids.add(pid)
                        continue
                    size = len(data)
                    if album and post["ext"] in PHOTO_EXTS and size > MAX_PHOTO_SIZE:
                        last_err = RuntimeError("photo > 10MB in album")
                        logger.info("[FumoQoder] skipping %s: photo > 10MB in album", pid)
                        failed_ids.add(pid)
                        continue
                    md5 = hashlib.md5(data).hexdigest()
                    reserved_md5 = (post.get("md5") or "").strip().lower()
                    if (
                        md5 in history_hashes
                        or md5 in batch_hashes
                        or (md5 in self._inflight_hashes and md5 != reserved_md5)
                    ):
                        last_err = RuntimeError(f"duplicate md5: {md5}")
                        logger.info("[FumoQoder] skipping %s: duplicate md5 %s", pid, md5)
                        failed_ids.add(pid)
                        continue
                    post["md5"] = md5
                    batch_hashes.add(md5)
                    self._inflight_hashes.add(md5)
                    all_hashes.add(md5)
                    logger.debug("[FumoQoder] RAW POST %r", post)
                    file = BytesIO(data)
                    file.name = f"fumo_{pid}{post['ext']}"
                    files.append(file)
                    sent.append(post)
                    sizes.append(size)
                    used_ids.add(pid)
                    # Убираем использованный пост из всех резервных очередей,
                    # чтобы другой слот его не взял повторно.
                    for rlist in reserves_by_src.values():
                        rlist[:] = [r for r in rlist if r["id"] != pid]
                    break
                if len(files) >= count:
                    break
            if not files:
                raise RuntimeError(f"download failed: {last_err}")

            kwargs = {}
            if len(files) == 1:
                ext = sent[0]["ext"]
                as_doc = ext == ".webp" or (
                    ext in PHOTO_EXTS
                    and (sizes[0] > MAX_PHOTO_SIZE or not self._photo_dims_ok(sent[0]))
                )
                if ext == ".webp":
                    kwargs["mime_type"] = "application/octet-stream"
                elif not as_doc:
                    kwargs["mime_type"] = EXT_MIME.get(ext)
                kwargs["force_document"] = as_doc
            if schedule:
                kwargs["schedule"] = datetime.fromtimestamp(schedule, timezone.utc)
            num = None if is_test else int(self._state_get("post_num", 0) or 0) + 1
            msg = await self.client.send_file(
                entity, files[0] if len(files) == 1 else files,
                caption=self._caption(sent, num), **kwargs,
            )
        finally:
            # Освободить все зарезервированные id и md5; в seen попадут только отправленные.
            for pid in all_reserved:
                self._inflight.discard(pid)
            for h in all_hashes:
                self._inflight_hashes.discard(h)

        if not is_test:
            self._commit_history([p["id"] for p in sent], [p.get("md5") for p in sent])
            updates = {
                "post_num": num,
                "last_post_ts": time.time(),
                "last_source": sent[0]["src"],
                "last_url": sent[0]["url"],
            }
            if schedule:
                updates["sched_pending"] = schedule
            self._state_update(**updates)
        logger.info(
            "[FumoQoder] %s n=%d src=%s id=%s target=%s msg_id=%s",
            "TEST" if is_test else ("SCHEDULED" if schedule else "SENT"),
            len(files), sent[0]["src"], sent[0]["id"],
            getattr(entity, "id", entity), getattr(msg, "id", "?"),
        )
        return sent

    @staticmethod
    def _utf16_len(s: str) -> int:
        return len(s.encode("utf-16-le")) // 2

    @staticmethod
    def _trim_broken_html(cut: str) -> str:
        amp = cut.rfind("&")
        if amp != -1 and ";" not in cut[amp:]:
            cut = cut[:amp]
        lt = cut.rfind("<")
        if lt != -1 and ">" not in cut[lt:]:
            cut = cut[:lt]
        return cut

    def _caption(self, posts, num: Optional[int] = None) -> str:
        if isinstance(posts, dict):
            posts = [posts]
        first = posts[0]
        now = datetime.now(timezone.utc)
        # Telegram parses captions as HTML, so every dynamic value must be escaped:
        # booru post URLs contain bare '&' (?page=post&s=view&id=..), which Telegram
        # rejects with "Failed to parse message" unless it is '&amp;'.
        vals = {
            "{source}": utils.escape_html(first["src"]),
            "{post}": utils.escape_html(first.get("post_url", "")),
            "{url}": utils.escape_html(first["url"]),
            "{tags}": utils.escape_html(first.get("tags", "")),
            "{id}": utils.escape_html(first["id"]),
            "{num}": str(num if num is not None else self._state_get("post_num", 0)),
            "{date}": now.strftime("%Y-%m-%d"),
            "{time}": now.strftime("%H:%M:%S"),
        }

        def render(t: str) -> str:
            return _PLACEHOLDER_RE.sub(lambda m: str(vals[m.group(0)]), t)

        parts = []
        # Escape the user's template too, so a literal '<' (e.g. "<3") can't break
        # Telegram's HTML caption parser; placeholders are then filled with
        # already-escaped values.
        raw_custom = self._get("caption", "") or ""
        custom = render(utils.escape_html(raw_custom))
        # Post counter: prepended unless the custom caption already uses {num}.
        if num is not None and "{num}" not in raw_custom:
            parts.append(f"<b>#{num}</b>")
        if custom:
            parts.append(custom)
        if self._get("meta", True):
            if len(posts) == 1:
                parts.append(
                    f"\U0001F338 {vals['{source}']} \u2022 \U0001F3F7 {vals['{tags}']}\n"
                    f"\U0001F517 {vals['{post}']}"
                )
            else:
                lines = [
                    f"{i}. \U0001F338 {utils.escape_html(p['src'])} "
                    f"\U0001F517 {utils.escape_html(p.get('post_url', ''))}"
                    for i, p in enumerate(posts, 1)
                ]
                parts.append("\n".join(lines))
        caption = "\n\n".join(parts)
        # Лимит Telegram считается в UTF-16 code units; эмодзи занимают по 2 единицы.
        if self._utf16_len(caption) > CAPTION_LIMIT:
            limit = CAPTION_LIMIT - 1
            acc, total = [], 0
            for ch in caption:
                w = 2 if ord(ch) > 0xFFFF else 1
                if total + w > limit:
                    break
                acc.append(ch)
                total += w
            cut = self._trim_broken_html("".join(acc))
            if cut.count("<b>") > cut.count("</b>"):
                while cut and self._utf16_len(cut) + 4 > limit:
                    cut = self._trim_broken_html(cut[:-1])
                if cut.count("<b>") > cut.count("</b>"):
                    cut += "</b>"
            caption = cut + "\u2026"
        return caption

    # ---------- target ----------

    async def _target(self):
        target = self._get("target", None)
        if target in (None, ""):
            return await self.client.get_entity("me")
        return await self.client.get_entity(target)

    # ---------- scheduler ----------

    async def _loop(self):
        await asyncio.sleep(10)
        while not self._stopping:
            try:
                # Gate BOTH modes on _next_post so we never hit Telegram every 15s:
                # in schedule mode a tick does get_entity + GetScheduledHistory RPCs,
                # which would otherwise run 5760 times a day and trigger FloodWait.
                if self._get("enabled", False) and time.time() >= self._next_post:
                    if self._get("schedule_mode", False):
                        await self._tick_schedule()
                    else:
                        await self._tick_live()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("[FumoQoder] loop error")
                self._next_post = max(self._next_post, time.time() + 60)
            await asyncio.sleep(15)

    async def _tick_live(self):
        try:
            await self._send(await self._target())
            self._next_post = time.time() + self._get("interval", DEFAULT_INTERVAL)
        except FloodWaitError as exc:
            logger.warning("[FumoQoder] FloodWait %ss", exc.seconds)
            self._next_post = time.time() + exc.seconds + 30
        except (ChatWriteForbiddenError, ChatAdminRequiredError) as exc:
            logger.warning("[FumoQoder] cannot write to target: %r", exc)
            self._next_post = time.time() + 300
        except Exception as exc:
            logger.error("[FumoQoder] autopost failed: %r", exc)
            self._next_post = time.time() + 60

    def _parse_post_time(self):
        """Return (hh, mm) from the stored '.fumotime' value, or None if unset/invalid."""
        raw = (self._get("post_time", "") or "").strip()
        if not raw or ":" not in raw:
            return None
        try:
            hh, mm = raw.split(":", 1)
            hh, mm = int(hh), int(mm)
        except ValueError:
            return None
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return hh, mm
        return None

    def _next_fire(self, base: float, now: Optional[float] = None, min_lead: float = 0.0) -> float:
        """When to publish the next post, given the last (already queued) one at `base`.

        With a `.fumotime` HH:MM set, the post goes at that local wall-clock time on
        the next date it falls in the future (spacing in whole days derived from the
        interval); otherwise it is simply `base + interval`.
        """
        interval = self._get("interval", DEFAULT_INTERVAL)
        anchor = now if now is not None else base
        floor = anchor + min_lead
        hm = self._parse_post_time()
        if hm is None:
            fire = base + interval
            if fire <= floor:
                fire = max(floor, anchor + interval)
            return fire
        hh, mm = hm
        days = max(1, int(round(interval / 86400)))
        d = datetime.fromtimestamp(base, tz=timezone.utc).astimezone().date()
        while True:
            # Пересчитываем таймзону на каждую дату, чтобы переход DST не сдвигал час.
            cand = datetime(d.year, d.month, d.day, hh, mm).astimezone()
            if cand.timestamp() > floor:
                return cand.timestamp()
            d += timedelta(days=days)

    async def _last_scheduled_ts(self, entity) -> float:
        """Publish time of the latest message in Telegram's Scheduled queue (0 if none).

        Reading the real queue (not just our own db) lets the module chain after posts
        the user scheduled by hand, and stays correct across reloads.
        """
        if GetScheduledHistoryRequest is None:
            return self._state_get("sched_pending", 0) or 0
        peer = await self.client.get_input_entity(entity)
        res = await self.client(GetScheduledHistoryRequest(peer=peer, hash=0))
        stamps = [
            m.date.timestamp() for m in getattr(res, "messages", [])
            if getattr(m, "date", None) is not None
        ]
        return max(stamps) if stamps else 0

    async def _tick_schedule(self):
        """Keep exactly one post queued in Telegram's Scheduled Messages.

        The chain is anchored to the newest message already in the queue: while that
        publish time is still in the future we do nothing; once it has fired (or the
        queue is empty) we queue the next one via `_next_fire`. Telegram publishes it
        server-side even if the userbot is offline in between.
        """
        now = time.time()
        try:
            entity = await self._target()
            last = await self._last_scheduled_ts(entity)
            if last > now:
                # A post is already pending in the queue — just track it.
                self._state_update(sched_pending=last)
                self._next_post = last
                return
            fire_at = self._next_fire(last if last else now, now, min_lead=30)
            await self._send(entity, schedule=fire_at)
            self._next_post = fire_at
        except FloodWaitError as exc:
            logger.warning("[FumoQoder] FloodWait %ss", exc.seconds)
            self._backoff(now + exc.seconds + 30)
        except (ChatWriteForbiddenError, ChatAdminRequiredError) as exc:
            logger.warning("[FumoQoder] cannot write to target: %r", exc)
            self._backoff(now + 300)
        except Exception as exc:
            logger.error("[FumoQoder] schedule failed: %r", exc)
            self._backoff(now + 60)

    def _backoff(self, ts: float):
        """Push the loop gate forward so a failing tick doesn't retry every 15s."""
        self._state_update(sched_pending=ts)
        self._next_post = ts

    def _rearm_schedule(self):
        """After a schedule-relevant setting changes, force the loop to re-check
        Telegram's queue on its next tick instead of waiting out the old timer.
        (_tick_schedule no-ops while a future post is already queued, so this can't
        double-post — it just makes target/time/interval edits take effect at once.)"""
        if self._get("schedule_mode", False):
            self._state_update(sched_pending=0)
            self._next_post = 0

    # ---------- commands ----------

    @loader.command(
        ru_doc="Включить/выключить автопостинг: .fumo on/off",
        en_doc="Toggle autoposting: .fumo on / .fumo off",
    )
    async def fumo(self, message):
        """Toggle autoposting: .fumo on / .fumo off"""
        args = utils.get_args_raw(message).lower()
        if args in ("on", "1", "enable"):
            self._set("enabled", True)
            self._rearm_schedule()
            await utils.answer(message, "\U0001F7E2 <b>Autoposting enabled.</b>")
        elif args in ("off", "0", "disable"):
            self._set("enabled", False)
            await utils.answer(message, "\U0001F534 <b>Autoposting disabled.</b>")
        else:
            state = "enabled" if self._get("enabled", False) else "disabled"
            await utils.answer(
                message, f"<b>Usage:</b> <code>.fumo on|off</code>\n<b>Current:</b> {state}"
            )

    @loader.command(
        ru_doc="Установить чат: .fumotarget @name|id, ответ, или пусто для текущего",
        en_doc="Set target chat: .fumotarget @name|id, reply, or empty for current chat",
    )
    async def fumotarget(self, message):
        """Set target chat: .fumotarget @name|id, reply to a message, or empty for current chat"""
        args = utils.get_args_raw(message).strip()
        if args:
            raw: Any = int(args) if args.lstrip("-").isdigit() else args
            try:
                entity = await self.client.get_entity(raw)
            except Exception as exc:
                await utils.answer(
                    message, f"\u274C <b>Cannot resolve target:</b>\n"
                    f"<code>{utils.escape_html(str(exc))}</code>",
                )
                return
            # Store the marked peer id (-100... for channels), not the bare entity.id,
            # or get_entity() would later resolve it as a user and fail after a restart.
            stored = tl_utils.get_peer_id(entity)
        elif message.is_reply:
            reply = await message.get_reply_message()
            if reply is None:
                entity, stored = await message.get_chat(), message.chat_id
            else:
                entity, stored = await reply.get_chat(), reply.chat_id
        else:
            entity, stored = await message.get_chat(), message.chat_id
        self._set("target", stored)
        self._rearm_schedule()
        title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(stored)
        await utils.answer(
            message, f"\U0001F3AF <b>Target:</b> <code>{utils.escape_html(str(title))}</code>"
        )

    @loader.command(
        ru_doc="Интервал: .fumointerval 30m / 2h / 90 (=минуты)",
        en_doc="Set interval: .fumointerval 30m / 2h / 90 (=minutes)",
    )
    async def fumointerval(self, message):
        """Set interval: .fumointerval 30m / 2h / 90 (=minutes)"""
        args = utils.get_args_raw(message).strip().lower()
        try:
            if args.endswith("h"):
                seconds = int(float(args[:-1]) * 3600)
            elif args.endswith("m"):
                seconds = int(float(args[:-1]) * 60)
            elif args.endswith("s"):
                seconds = int(float(args[:-1]))
            else:
                seconds = int(float(args) * 60)
        except (ValueError, TypeError, OverflowError):
            await utils.answer(message, "\u26A0\uFE0F <b>Example:</b> <code>.fumointerval 30m</code>")
            return
        if not MIN_INTERVAL <= seconds <= MAX_INTERVAL:
            await utils.answer(message, "\u26A0\uFE0F <b>Interval: 1 minute .. 7 days.</b>")
            return
        self._set("interval", seconds)
        if self._get("schedule_mode", False):
            self._rearm_schedule()
        else:
            # Count from now, not from a possibly stale last_post_ts — otherwise
            # changing the interval after idle would fire a post within seconds.
            self._next_post = time.time() + seconds
        await utils.answer(message, f"\u23F1 <b>Interval:</b> <code>{fmt_interval(seconds)}</code>")

    @loader.command(
        ru_doc="Свой текст подписи (плейсхолдеры {source}{post}{url}{tags}{num}{date}{time}); пусто — очистить",
        en_doc="Custom caption text (placeholders allowed); empty clears it",
    )
    async def fumocaption(self, message):
        """Custom caption text; placeholders {source}{post}{url}{tags}{id}{num}{date}{time}"""
        caption = utils.get_args_raw(message)
        self._set("caption", caption)
        await utils.answer(
            message, "\U0001F4DD <b>Caption updated.</b>" if caption
            else "\U0001F4DD <b>Caption cleared.</b>"
        )

    @loader.command(
        ru_doc="Вкл/выкл авто-футер (источник, теги, ссылка) под картинкой",
        en_doc="Toggle auto metadata footer under the image",
    )
    async def fumometa(self, message):
        """Toggle the auto metadata footer (source, tags, post link)"""
        args = utils.get_args_raw(message).lower()
        if args in ("on", "1", "enable"):
            self._set("meta", True)
        elif args in ("off", "0", "disable"):
            self._set("meta", False)
        else:
            state = "on" if self._get("meta", True) else "off"
            await utils.answer(message, f"<b>Meta footer:</b> {state}\n<code>.fumometa on|off</code>")
            return
        state = "on" if self._get("meta", True) else "off"
        await utils.answer(message, f"\U0001F4DD <b>Meta footer:</b> {state}")

    @loader.command(
        ru_doc="Теги по источникам: .fumotags <safebooru|konachan> <теги>; без аргументов — показать",
        en_doc="Per-source tags: .fumotags <source> <tags>; no args shows current",
    )
    async def fumotags(self, message):
        """Per-source tags: .fumotags <source> <tags>; no args shows all"""
        raw = utils.get_args_raw(message).strip()
        parts = raw.split(None, 1)
        all_src = BOORU_SOURCES
        if not parts:
            lines = [f"<code>{s}</code>: {utils.escape_html(self._tags_for(s))}" for s in all_src]
            await utils.answer(message, "\U0001F3F7 <b>Tags per source:</b>\n" + "\n".join(lines))
            return
        source = parts[0].lower()
        if source not in all_src:
            await utils.answer(
                message, f"\u26A0\uFE0F <b>Unknown source.</b> Use: <code>{', '.join(all_src)}</code>"
            )
            return
        if len(parts) == 1:
            await utils.answer(
                message, f"\U0001F3F7 <b>{source}:</b> <code>{utils.escape_html(self._tags_for(source))}</code>"
            )
            return
        self._set(f"tags_{source}", parts[1])
        await utils.answer(
            message, f"\U0001F3F7 <b>{source} tags:</b> <code>{utils.escape_html(parts[1])}</code>"
        )

    @loader.command(
        ru_doc="Блэклист минус-тегов для booru: .fumoexclude nude gore (пусто — очистить)",
        en_doc="Global minus-tag blacklist for boorus: .fumoexclude nude gore",
    )
    async def fumoexclude(self, message):
        """Global minus-tag blacklist for boorus: .fumoexclude nude gore (empty clears)"""
        raw = utils.get_args_raw(message).strip()
        self._set("exclude", raw)
        shown = utils.escape_html(raw) if raw else "\u2014"
        await utils.answer(message, f"\U0001F6AB <b>Exclude:</b> <code>{shown}</code>")

    @loader.command(
        ru_doc="Вкл/выкл Reddit как источник (миксуется с booru): .fumoreddit on/off",
        en_doc="Toggle the Reddit source (mixed with the boorus): .fumoreddit on/off",
    )
    async def fumoreddit(self, message):
        """Toggle the Reddit source (mixed in with the boorus)"""
        args = utils.get_args_raw(message).lower()
        if args in ("on", "1", "enable"):
            self._set("reddit", True)
        elif args in ("off", "0", "disable"):
            self._set("reddit", False)
        else:
            state = "on" if self._get("reddit", True) else "off"
            await utils.answer(message, f"<b>Reddit:</b> {state}\n<code>.fumoreddit on|off</code>")
            return
        state = "on" if self._get("reddit", True) else "off"
        await utils.answer(message, f"\U0001F4E1 <b>Reddit source:</b> {state}")

    @loader.command(
        ru_doc="Сабреддит: .fumosub Fumofumo (пусто — сброс)",
        en_doc="Set subreddit: .fumosub Fumofumo (empty resets)",
    )
    async def fumosub(self, message):
        """Set the subreddit for the Reddit source (default Fumofumo)"""
        sub = utils.get_args_raw(message).strip().replace("r/", "").replace("/", "")
        self._set("subreddit", sub or DEFAULT_SUBREDDIT)
        await utils.answer(
            message, f"\U0001F4E1 <b>Subreddit:</b> <code>r/{utils.escape_html(sub or DEFAULT_SUBREDDIT)}</code>"
        )

    @loader.command(
        ru_doc="Автопостинг через отложенные сообщения Telegram: .fumoschedule on/off",
        en_doc="Autopost via Telegram Scheduled Messages: .fumoschedule on/off",
    )
    async def fumoschedule(self, message):
        """Use Telegram's native Scheduled Messages: the post is queued server-side
        and published even if the userbot is offline at that moment."""
        args = utils.get_args_raw(message).lower()
        if args in ("on", "1", "enable"):
            self._set("schedule_mode", True)
            self._state_update(sched_pending=0)
            self._next_post = 0  # let the gated loop queue the first post promptly
            await utils.answer(
                message, "\U0001F4C5 <b>Schedule mode ON.</b> Next posts go to "
                "Telegram's Scheduled Messages queue (published even if the bot is offline)."
            )
        elif args in ("off", "0", "disable"):
            self._set("schedule_mode", False)
            self._state_update(sched_pending=0)
            self._next_post = time.time() + self._get("interval", DEFAULT_INTERVAL)
            await utils.answer(
                message, "\U0001F4C5 <b>Schedule mode OFF.</b> Posts are sent live when due. "
                "<i>Note: messages already in Telegram's Scheduled queue are not removed.</i>"
            )
        else:
            state = "on" if self._get("schedule_mode", False) else "off"
            await utils.answer(
                message, f"<b>Schedule mode:</b> {state}\n<code>.fumoschedule on|off</code>"
            )

    @loader.command(
        ru_doc="Во сколько слать отложенные посты: .fumotime 07:00 (off — сброс); время по часовому поясу машины",
        en_doc="Wall-clock time for scheduled posts: .fumotime 07:00 (off resets); machine local time",
    )
    async def fumotime(self, message):
        """Set the time of day (HH:MM, machine local time) scheduled posts are published at.

        Each next post goes on the following date at this time, chained after the last
        message already in Telegram's Scheduled queue. 'off' (or empty) clears it and
        falls back to plain interval spacing.
        """
        args = utils.get_args_raw(message).strip()
        if args.lower() in ("off", "clear", "none", ""):
            self._set("post_time", "")
            self._rearm_schedule()
            await utils.answer(
                message, "\u23F0 <b>Post time cleared.</b> Scheduled posts now use plain interval spacing."
            )
            return
        parts = args.split(":")
        ok = len(parts) == 2 and all(p.strip().isdigit() for p in parts)
        if ok:
            hh, mm = int(parts[0]), int(parts[1])
            ok = 0 <= hh <= 23 and 0 <= mm <= 59
        if not ok:
            await utils.answer(
                message, "\u26A0\uFE0F <b>Example:</b> <code>.fumotime 07:00</code> "
                "(24h format, machine local time)"
            )
            return
        val = f"{hh:02d}:{mm:02d}"
        self._set("post_time", val)
        self._rearm_schedule()
        await utils.answer(
            message, f"\u23F0 <b>Scheduled posts at</b> <code>{val}</code> (local time). "
            "Each next date after the last queued post."
        )

    @loader.command(
        ru_doc="Счётчик постов (#N в подписи): .fumonum 57 — задать своё число; без аргумента — показать",
        en_doc="Post counter (#N in caption): .fumonum 57 sets your own number; no args shows it",
    )
    async def fumonum(self, message):
        """Show or set the post counter that appears as #N at the top of each caption."""
        args = utils.get_args_raw(message).strip()
        if not args:
            num = int(self._state_get("post_num", 0) or 0)
            await utils.answer(
                message, f"\U0001F522 <b>Post counter:</b> <code>#{num}</code> "
                "(next post = <code>#{}</code>)\n<i>Set your own:</i> <code>.fumonum 57</code>".format(num + 1)
            )
            return
        try:
            num = int(args)
        except ValueError:
            await utils.answer(message, "\u26A0\uFE0F <b>Example:</b> <code>.fumonum 57</code>")
            return
        if num < 0:
            await utils.answer(message, "\u26A0\uFE0F <b>Number must be >= 0.</b>")
            return
        self._state_update(post_num=num)
        await utils.answer(
            message, f"\U0001F522 <b>Counter set to</b> <code>#{num}</code>, "
            f"next post will be <code>#{num + 1}</code>."
        )

    @loader.command(
        ru_doc="Сколько картинок за одну отправку: .fumocount 1-10",
        en_doc="How many pictures per send: .fumocount 1-10",
    )
    async def fumocount(self, message):
        """How many pictures to send at once (album), 1..10"""
        args = utils.get_args_raw(message).strip()
        try:
            count = int(args)
        except ValueError:
            await utils.answer(message, "\u26A0\uFE0F <b>Example:</b> <code>.fumocount 3</code>")
            return
        if not 1 <= count <= MAX_COUNT:
            await utils.answer(message, f"\u26A0\uFE0F <b>Count: 1 .. {MAX_COUNT}.</b>")
            return
        self._set("count", count)
        await utils.answer(message, f"\U0001F5BC <b>Per send:</b> <code>{count}</code>")

    @loader.command(
        ru_doc="Медиа с Reddit: .fumoredditmedia pics|videos|all",
        en_doc="Reddit media type: .fumoredditmedia pics|videos|all",
    )
    async def fumoredditmedia(self, message):
        """What to fetch from Reddit: pics, videos or all"""
        args = utils.get_args_raw(message).strip().lower()
        if args not in ("pics", "videos", "all"):
            state = self._get("reddit_media", "pics")
            await utils.answer(
                message, f"<b>Reddit media:</b> {state}\n"
                "<code>.fumoredditmedia pics|videos|all</code>"
            )
            return
        self._set("reddit_media", args)
        note = ""
        if args in ("videos", "all") and not self._ffmpeg():
            note = ("\n\u26A0\uFE0F <b>ffmpeg not found</b> — Reddit videos will be skipped "
                    "(they need it to restore the sound). How to install ffmpeg depends on "
                    "the device/OS the userbot runs on.")
        await utils.answer(message, f"\U0001F4E1 <b>Reddit media:</b> <code>{args}</code>{note}")

    @loader.command(
        ru_doc="Способ брать список постов Reddit: .fumoredditmode auto|arctic|pullpush",
        en_doc="Reddit listing method: .fumoredditmode auto|arctic|pullpush",
    )
    async def fumoredditmode(self, message):
        """Which public Reddit archive to list posts from (Reddit itself is IP-blocked)."""
        args = utils.get_args_raw(message).strip().lower()
        if args not in ("auto", "arctic", "pullpush"):
            await utils.answer(
                message, f"<b>Reddit mode:</b> {self._reddit_mode()}\n"
                "<code>.fumoredditmode auto|arctic|pullpush</code>\n"
                "<i>auto = Arctic Shift, on failure PullPush;\n"
                "arctic / pullpush = that archive only</i>"
            )
            return
        self._set("reddit_mode", args)
        await utils.answer(message, f"\U0001F4E1 <b>Reddit mode:</b> <code>{args}</code>")

    @loader.command(
        ru_doc="Домен Konachan: .fumokonachan net|com (net — safe, com — R-18 с фильтром)",
        en_doc="Konachan domain: .fumokonachan net|com (net = safe, com = R-18 filtered)",
    )
    async def fumokonachan(self, message):
        """Switch Konachan domain: konachan.net (safe) or konachan.com (R-18, rating-filtered)"""
        args = utils.get_args_raw(message).strip().lower().replace("konachan.", "")
        if args not in ("net", "com"):
            cur = (self._get("konachan_domain", "konachan.net") or "konachan.net").split(".")[-1]
            await utils.answer(
                message, f"<b>Konachan:</b> konachan.{cur}\n<code>.fumokonachan net|com</code>"
            )
            return
        self._set("konachan_domain", f"konachan.{args}")
        note = " (safe)" if args == "net" else " (R-18, only rating:safe is fetched)"
        await utils.answer(message, f"\U0001F338 <b>Konachan:</b> <code>konachan.{args}</code>{note}")

    @loader.command(
        ru_doc="Приоритетный источник: .fumopriority safebooru|konachan|reddit|off",
        en_doc="Priority source: .fumopriority safebooru|konachan|reddit|off",
    )
    async def fumopriority(self, message):
        """Prefer one source in the random mix: .fumopriority safebooru|konachan|reddit|off"""
        args = utils.get_args_raw(message).strip().lower()
        if not args:
            cur = (self._get("priority", "") or "").strip() or "off"
            await utils.answer(
                message, f"<b>Priority:</b> <code>{utils.escape_html(cur)}</code>\n"
                "<code>.fumopriority safebooru|konachan|reddit|off</code>"
            )
            return
        if args in ("off", "none", "clear", "equal"):
            self._set("priority", "")
            await utils.answer(message, "\u2696\uFE0F <b>Priority:</b> <code>off</code> (equal mix)")
            return
        if args not in SOURCE_MAP:
            await utils.answer(
                message, "\u26A0\uFE0F <b>Usage:</b> <code>.fumopriority safebooru|konachan|reddit|off</code>"
            )
            return
        self._set("priority", args)
        note = ""
        if args == "reddit" and not self._get("reddit", True):
            note = "\n\u26A0\uFE0F <i>Reddit source is currently disabled (.fumoreddit on).</i>"
        await utils.answer(message, f"\u2B50 <b>Priority:</b> <code>{args}</code>{note}")

    @loader.command(
        ru_doc="Отправить фумо сейчас: .fumotest [safebooru|konachan|reddit] [count]",
        en_doc="Post fumo now: .fumotest [source] [count]",
    )
    async def fumotest(self, message):
        """Post fumo right now; optional source (safebooru|konachan|reddit) and count"""
        args = utils.get_args_raw(message).split()
        source, count = None, None
        for a in args[:2]:
            if a.lower() in SOURCE_MAP:
                source = a.lower()
            elif a.isdigit():
                count = int(a)
            else:
                await utils.answer(
                    message, "\u26A0\uFE0F <b>Usage:</b> <code>.fumotest [safebooru|konachan|"
                    "reddit] [count]</code>"
                )
                return
        status = await utils.answer(message, "\U0001F50E <b>Fetching fumo...</b>")
        try:
            sent = await self._send(await message.get_chat(), source=source, count=count, is_test=True)
        except FloodWaitError as exc:
            await utils.answer(status, f"\U0001F40C <b>FloodWait:</b> <code>{exc.seconds}s</code>")
            return
        except Exception as exc:
            logger.error("[FumoQoder] fumotest failed (source=%s): %r", source, exc)
            await utils.answer(
                status, f"\u274C <b>Failed{' (' + source + ')' if source else ''}:</b>\n"
                f"<code>{utils.escape_html(str(exc))}</code>"
            )
            return
        srcs = ", ".join(dict.fromkeys(p["src"] for p in sent))
        await utils.answer(
            status, f"\u2705 <b>Sent {len(sent)}.</b> <i>Source:</i> {utils.escape_html(srcs)}"
        )

    @loader.command(
        ru_doc="Очистить историю отправленных картинок: .fumoreset",
        en_doc="Clear the sent-images history: .fumoreset",
    )
    async def fumoreset(self, message):
        """Clear the seen-posts history so old pictures can be posted again (settings are kept)"""
        ids, _ = self._seen_data()
        count = len(ids)
        self._set("seen", {"ids": [], "md5": []})
        self._set("history", [])
        await utils.answer(
            message, f"\U0001F9F9 <b>History cleared:</b> <code>{count}</code> ids. "
            "Previously sent posts can appear again."
        )

    @loader.command(
        ru_doc="Показать все настройки и активные источники",
        en_doc="Show all settings and enabled sources",
    )
    async def fumostatus(self, message):
        """Show all settings and which sources are active"""
        target = self._get("target", None)
        target_str = str(target) if target else "Saved Messages"
        last_time = self._state_get("last_post_ts", 0)
        last_str = (
            datetime.fromtimestamp(last_time, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            if last_time else "never"
        )
        if self._get("enabled", False):
            remain = max(0, int(self._next_post - time.time()))
            mode = " (scheduled)" if self._get("schedule_mode", False) else ""
            state = f"\U0001F7E2 enabled{mode}, next post in <code>{fmt_interval(remain)}</code>"
        else:
            state = "\U0001F534 disabled"

        reddit_enabled = self._get("reddit", True)
        active = ["safebooru", f"konachan({(self._get('konachan_domain', 'konachan.net') or 'konachan.net').split('.')[-1]})"]
        if reddit_enabled:
            active.append(f"reddit(r/{self._get('subreddit', DEFAULT_SUBREDDIT)})")

        statuses = getattr(self, "_source_status", {})
        health = [
            f"{name}: {statuses.get(name, 'not checked')}"
            for name in ("safebooru", "konachan")
        ]
        if reddit_enabled:
            health.append(f"reddit: {statuses.get('reddit', 'not checked')}")
            mode = self._reddit_mode()
            archives = ("arctic", "pullpush") if mode == "auto" else (mode,)
            for archive in archives:
                key = f"reddit/{archive}"
                if key in statuses:
                    health.append(f"{key}: {statuses[key]}")

        await utils.answer(
            message,
            "\U0001F338 <b>FumoQoder</b>\n\n"
            f"<b>Status:</b> {state}\n"
            f"<b>Target:</b> <code>{utils.escape_html(target_str)}</code>\n"
            f"<b>Interval:</b> <code>{fmt_interval(self._get('interval', DEFAULT_INTERVAL))}</code>\n"
            f"<b>Per send:</b> <code>{self._get('count', 1)}</code>\n"
            f"<b>Post counter:</b> <code>#{int(self._state_get('post_num', 0) or 0)}</code>\n"
            f"<b>Schedule mode:</b> {'on' if self._get('schedule_mode', False) else 'off'}\n"
            f"<b>Post time:</b> <code>{utils.escape_html(self._get('post_time', '') or '—')}</code>\n"
            f"<b>Sources:</b> <code>{utils.escape_html(', '.join(active))}</code>\n"
            f"<b>Priority:</b> <code>{utils.escape_html((self._get('priority', '') or '').strip() or 'off')}</code>\n"
            f"<b>Source health:</b> <code>{utils.escape_html(', '.join(health))}</code>\n"
            f"<b>Reddit media:</b> <code>{utils.escape_html(self._get('reddit_media', 'pics'))}</code>\n"
            f"<b>ffmpeg (video sound):</b> <code>{'found' if self._ffmpeg() else 'NOT found — videos skipped'}</code>\n"
            f"<b>Reddit mode:</b> <code>{utils.escape_html(self._reddit_mode())}</code>\n"
            f"<b>Meta footer:</b> {'on' if self._get('meta', True) else 'off'}\n"
            f"<b>Caption:</b> <code>{utils.escape_html(self._get('caption', '') or '—')}</code>\n"
            f"<b>Exclude:</b> <code>{utils.escape_html(self._exclude() or '—')}</code>\n"
            f"<b>Last post:</b> <code>{last_str}</code> "
            f"({utils.escape_html(self._state_get('last_source', '') or '—')})",
        )

    @loader.command(
        ru_doc="Список команд FumoQoder с примерами",
        en_doc="FumoQoder command list with examples",
    )
    async def fumohelp(self, message):
        """Show all FumoQoder commands with examples"""
        await utils.answer(
            message,
            "\U0001F338 <b>FumoQoder — commands</b>\n\n"
            "<b>Autoposting</b>\n"
            "<code>.fumo on</code> / <code>.fumo off</code> — enable/disable\n"
            "<code>.fumotarget @mychannel</code> — where to post (or reply / empty = current chat)\n"
            "<code>.fumointerval 30m</code> — how often (30m / 2h / 90 = minutes)\n"
            "<code>.fumocount 3</code> — how many pictures per send (1..10, album)\n"
            "<code>.fumoschedule on</code> — queue posts as Telegram Scheduled Messages "
            "(published even if the bot is offline)\n"
            "<code>.fumotime 07:00</code> — publish scheduled posts at this local time, "
            "chained after the last queued post (off = plain interval)\n"
            "<code>.fumonum 57</code> — set the post counter (#57 → #58 …); no args shows it\n\n"
            "<b>Caption</b>\n"
            "<code>.fumocaption Fumo time! {source}</code> — custom text "
            "({source} {post} {url} {tags} {id} {num} {date} {time}); empty = clear\n"
            "<code>.fumometa off</code> — hide source/tags/link footer\n\n"
            "<b>Sources & tags</b>\n"
            "<code>.fumotags</code> — show tags per source\n"
            "<code>.fumotags safebooru fumo_(doll) touhou</code> — set tags for one source\n"
            "<code>.fumoexclude nude gore</code> — minus-tag blacklist for boorus\n"
            "<code>.fumokonachan net|com</code> — konachan.net (safe) / konachan.com (R-18, filtered)\n"
            "<code>.fumopriority safebooru|konachan|reddit|off</code> — prefer one source in mix\n\n"
            "<b>Reddit</b>\n"
            "<code>.fumoreddit on|off</code> — Reddit source (mixed with the boorus)\n"
            "<code>.fumosub Fumofumo</code> — subreddit\n"
            "<code>.fumoredditmedia pics|videos|all</code> — what to fetch\n"
            "<code>.fumoredditmode auto|arctic|pullpush</code> — which Reddit archive to list "
            "from (Reddit itself is IP-blocked; auto = Arctic, then PullPush)\n\n"
            "<b>Misc</b>\n"
            "<code>.fumotest</code> — post now\n"
            "<code>.fumotest reddit 2</code> — post 2 from a specific source\n"
            "<code>.fumoreset</code> — clear sent-images history (settings are kept)\n"
            "<code>.fumostatus</code> — all settings\n",
        )


def fmt_interval(seconds: int) -> str:
    seconds = int(seconds)
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds and not parts:
        parts.append(f"{seconds}s")
    return " ".join(parts) or "0s"
