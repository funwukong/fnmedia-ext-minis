#!/usr/bin/env python3
"""红果剧场（HGDJ）虚拟媒体库：只分流红果数据，不与其它源聚合。

数据引擎是内嵌的 hongguo-web 核心（Node 子进程，见 hongguo_engine.py
与 assets/hongguo/NOTICE.md），监听 ``http://127.0.0.1:18099``，提供：

- ``GET /latest?genre=short_play``  -> ``{"items":[...]}``（最新上架）
- ``GET /browse?genre=<genre>``     -> ``{"items":[...],"has_more","next_offset"}``
- ``GET /episodes?series_id=<sid>`` -> ``{"meta":{...},"episodes":[...]}``
- ``GET /stream?series_id=<sid>&ep=<n>`` -> 解密 mp4 流（支持 Range）

本模块做 **客户端 + 飞牛伪装**：拉取引擎元数据，伪造飞牛原生
item/season/episode/stream 结构，播放请求代理到引擎 ``/stream``。
整条播放链走“云盘直连”类型（``cloud_storage_info={cloud_storage_type:2}``
+ ``isDirectLinkEnabled:1``），以绕过飞牛原生播放器对非网盘直链报
-99985 的限制（与 aimimang 同思路）。

开关（config.py DEFAULTS）：``hgdj_enabled=False``（管理页可开关）、
``hgdj_url``（留空=内嵌引擎；填自定义地址=外置同协议服务）、
``hgdj_cache_max_mb=2048``（解密缓存字节上限）。默认关闭；打开后
引擎自动拉起、库自动加载，无需 Docker 或另行部署。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import time
from pathlib import Path
from typing import Any, Optional

import httpx

import hongguo_engine
from config import config

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("hgdj")

# 与 app.py:60 保持一致；播放直链与代理路由都挂在这个前缀下。
ONLINE_PREFIX = "/v/media/online"
# 旧版外置 companion 的默认地址：配置里残留此值时按内嵌引擎处理。
HGDJ_LEGACY_URL = "http://127.0.0.1:18098"
HGDJ_LIB_GUID = "on" + hashlib.md5(b"fnv-hgdj-lib").hexdigest()[:30]
HGDJ_LIB_NAME = "红果剧场"
HGDJ_TTL = 6 * 3600        # 库刷新间隔（秒）：全量建库要打几十个上游签名请求，太频繁会拖卡整机
HGDJ_DETAIL_TTL = 3600     # 单部详情解析缓存时长（秒）
# 引擎分类（hongguo-web genre）：真人短剧 / 漫剧 / AI短剧
HGDJ_GENRES = ("short_play", "comic_series", "ai_series")
_BROWSE_MAX_PAGES = 10     # 每分类最多翻页数
_BROWSE_PAGE_LIMIT = 120   # 引擎单页上限（旧值 60 且首屏不回 has_more，
                           # 实际只拿到最新上架 60 部）

STATE = Path(__file__).resolve().parent.parent / "state" / "hgdj" / "library.json"

# 模块级缓存（进程内，避免每个请求都打引擎）。
_config_cache: tuple[float, tuple[bool, str, bool]] = (0.0, (False, "", True))
_disk_loaded = False
_refreshing = False
_cache: dict[str, Any] = {"ts": 0.0, "items": {}, "order": [], "totals": {},
                          "total_pages": {}, "all_loaded": False}
_cache_lock = threading.Lock()
_resolve_lock = threading.Lock()
_last_fetch_stats: dict = {}
_last_play: dict = {}


# --------------------------------------------------------------------------- #
# guid / 配置
# --------------------------------------------------------------------------- #
def hgdj_guid_of(sid: Any) -> str:
    return "on" + hashlib.md5(("fnv-hgdj-" + str(sid)).encode()).hexdigest()[:30]


def series_guid_of(sid: Any) -> str:
    return hgdj_guid_of(sid)


def season_guid_of(series_guid: str) -> str:
    return f"hgdj-season:{series_guid}"


def episode_guid_of(series_guid: str, ep: int) -> str:
    return f"hgdj-ep:{series_guid}:{ep}"


def media_guid_of(series_guid: str, ep: int) -> str:
    return f"hgdj-mg:{series_guid}:{ep}"


def parse_hgdj_mg(mg: str) -> Optional[tuple[str, int]]:
    """hgdj-mg:<series_guid>:<ep> -> (series_guid, ep)。"""
    if not mg.startswith("hgdj-mg:"):
        return None
    rest = mg[len("hgdj-mg:"):]
    try:
        sg, ep = rest.rsplit(":", 1)
        return sg, int(ep)
    except ValueError:
        return None


def is_hgdj_series(g: str) -> bool:
    if g == HGDJ_LIB_GUID or g.startswith("hgdj-season:"):
        return True
    if not (g.startswith("on") and len(g) == 32):
        return False
    # 进程重启后直达详情/播放时缓存可能还没从磁盘载入，
    # 不载入就判定 False、落到官方后端报「无法访问」。
    _ensure_disk_loaded()
    return bool(_cache["items"].get(g, {}).get("hgdj"))


def is_hgdj_episode(g: str) -> bool:
    return g.startswith("hgdj-ep:")


def is_hgdj_media_guid(mg: str) -> bool:
    return mg.startswith("hgdj-mg:")


def series_guid_of(guid: str) -> str:
    """任意红果 guid（剧/季/集/media）→ 剧 guid；非红果返回空串。

    客户端点详情页播放时传的常是剧 guid 而非集 guid，只认集 guid
    会落到官方后端报「资源不存在」。"""
    if not guid:
        return ""
    if guid.startswith("hgdj-ep:") or guid.startswith("hgdj-mg:"):
        return guid.split(":", 1)[1].rsplit(":", 1)[0]
    if guid.startswith("hgdj-season:"):
        return guid[len("hgdj-season:"):]
    if guid != HGDJ_LIB_GUID and is_hgdj_series(guid):
        return guid
    return "" 


def lib_guid() -> str:
    return HGDJ_LIB_GUID


def enabled() -> bool:
    return bool(config.read("hgdj_enabled",False))


def _cfg() -> tuple[bool, str, bool]:
    """(开关, 引擎基地址, 是否内嵌引擎)。

    hgdj_url 留空或残留旧 companion 默认地址 -> 内嵌引擎；
    填了其它地址 -> 外置同协议服务（不拉起内嵌子进程、不带本地密钥）。
    """
    global _config_cache
    now = time.time()
    if now - _config_cache[0] < 2.0:
        return _config_cache[1]
    url = str(config.read("hgdj_url", "") or "").strip().rstrip("/")
    if not url or url == HGDJ_LEGACY_URL:
        val = (enabled(), hongguo_engine.BASE_URL, True)
    else:
        val = (enabled(), url, False)
    _config_cache = (now, val)
    return val


def embedded_mode() -> bool:
    return _cfg()[2]


def invalidate_config_cache() -> None:
    """管理页改开关后清掉 2 秒配置缓存，让 kick_refresh 读到新值。"""
    global _config_cache
    _config_cache = (0.0, _config_cache[1])


async def _auth_headers(embedded: bool) -> dict[str, str]:
    if not embedded:
        return {}
    key = await hongguo_engine.api_key()
    return {"x-api-key": key} if key else {}


async def _ensure_engine(embedded: bool) -> bool:
    """内嵌模式确保子进程在跑；外置模式恒 True（可用性由请求本身验证）。"""
    if not embedded:
        return True
    return await hongguo_engine.ensure_running()


# --------------------------------------------------------------------------- #
# 引擎请求
# --------------------------------------------------------------------------- #
async def _get_json(client: httpx.AsyncClient, url: str,
                    headers: Optional[dict] = None,
                    timeout: float = 30.0) -> Optional[dict]:
    try:
        r = await client.get(url, headers=headers or {}, timeout=timeout)
        if r.status_code >= 400:
            _log.debug("_get_json %s -> HTTP %s", url, r.status_code)
            return None
        j = r.json()
        return j if isinstance(j, dict) else None
    except (httpx.HTTPError, ValueError):
        _log.debug("_get_json failed: %s", url, exc_info=True)
        return None


def _http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=httpx.Timeout(30), trust_env=False, follow_redirects=True)


# --------------------------------------------------------------------------- #
# 原始条目 -> 内部 rec
# --------------------------------------------------------------------------- #
def _raw_rec(raw: dict) -> dict:
    sid = raw.get("series_id") or raw.get("seriesId")
    title = raw.get("title") or raw.get("series_name") or raw.get("name") or ""
    cover = raw.get("cover") or raw.get("series_cover") or ""
    intro = raw.get("abstract") or raw.get("series_intro") or raw.get("intro") or ""
    tags = raw.get("tags") or []
    if isinstance(tags, str):
        tags = [t.strip() for t in tags.split(",") if t.strip()]
    try:
        n = int(raw.get("episode_cnt") or 0)
    except (TypeError, ValueError):
        n = 0
    n = max(0, min(n, 1000))
    eps = [{"name": f"第{i}集", "hgdj_ep": i} for i in range(1, n + 1)]
    g = hgdj_guid_of(sid)
    return {
        "title": title,
        "overview": intro,
        "pic": cover,
        "pic_cms": cover,
        "tags": tags,
        "year": 2026,
        "site": HGDJ_LIB_NAME,
        "episode_cnt": n,
        "hgdj": True,
        "hgdj_sid": sid,
        "hgdj_resolved": False,
        "hgdj_last_try": 0.0,
        "tv": 0,
        "eps": eps,
        "guid": g,
    }


def _merge(rec: dict, old: dict | None) -> dict:
    if old is None:
        return rec
    # 已解析详情优先；缺字段则补旧值。
    for k, v in old.items():
        if k not in rec or rec[k] in (None, "", [], {}):
            rec[k] = v
    rec["hgdj_resolved"] = old.get("hgdj_resolved", rec.get("hgdj_resolved", False))
    return rec


# --------------------------------------------------------------------------- #
# 库加载 / 缓存
# --------------------------------------------------------------------------- #
_last_save_ts = 0.0
_save_lock = threading.Lock()


def _save(force: bool = False) -> None:
    """落盘节流：整库 JSON 有 MB 级，详情打开就同步写会卡事件循环。
    30 秒内只写一次，后台线程写；建库完成等关键点 force。"""
    global _last_save_ts
    now = time.time()
    with _save_lock:
        if not force and now - _last_save_ts < 30:
            return
        _last_save_ts = now
        snapshot = json.dumps(_cache, ensure_ascii=False)

    def _write() -> None:
        try:
            STATE.parent.mkdir(parents=True, exist_ok=True)
            tmp = STATE.with_suffix(".tmp")
            tmp.write_text(snapshot, encoding="utf-8")
            tmp.replace(STATE)
        except OSError:
            _log.warning("hgdj cache save failed", exc_info=True)

    threading.Thread(target=_write, daemon=True).start()


def _load_disk() -> bool:
    global _cache, _disk_loaded
    _disk_loaded = True
    try:
        j = json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        _log.debug("_load_disk failed", exc_info=True)
        return False
    if not isinstance(j, dict) or not isinstance(j.get("items"), dict):
        return False
    j.setdefault("order", list(j["items"].keys()))
    j.setdefault("ts", 0.0)
    j.setdefault("all_loaded", False)
    with _cache_lock:
        _cache = j
    return True


def _ensure_disk_loaded() -> None:
    if not _disk_loaded:
        _load_disk()


def _stale() -> bool:
    return time.time() - _cache.get("ts", 0.0) > HGDJ_TTL


def _covers() -> list[str]:
    out: list[str] = []
    for g in _cache.get("order", []):
        rec = _cache["items"].get(g)
        if rec and rec.get("pic_cms"):
            out.append(rec["pic_cms"])
        if len(out) >= 12:
            break
    return out


def cached_posters(n: int = 6) -> list[str]:
    _ensure_disk_loaded()
    return _covers()[:n]


def total() -> int:
    _ensure_disk_loaded()
    return len(_cache.get("order", []))


def poster_of(guid: str) -> str:
    rec = _cache["items"].get(guid)
    return rec.get("pic_cms") or "" if rec else ""


def series_guids() -> list[str]:
    return list(_cache.get("order", []))


def browse_guids(page: int, size: int) -> tuple[list[str], int, int]:
    order = _cache.get("order", [])
    total_n = len(order)
    pages = max(1, (total_n + size - 1) // size) if size > 0 else 1
    page = max(1, min(page, pages))
    start = (page - 1) * size
    return order[start:start + size], total_n, pages


async def series_detail(guid: str) -> Optional[dict]:
    await ensure_resolved(guid)
    with _cache_lock:
        rec = _cache["items"].get(guid)
        if rec is None:
            return None
        rec = dict(rec)
    if not rec.get("eps"):
        n = int(rec.get("episode_cnt") or 0) or 0
        rec["eps"] = [{"name": f"第{i}集", "hgdj_ep": i} for i in range(1, n + 1)]
    return rec


def episode_num(rec: dict) -> int:
    if rec.get("hgdj_ep"):
        return int(rec["hgdj_ep"])
    if rec.get("episode_number"):
        return int(rec["episode_number"])
    eps = rec.get("eps") or []
    if eps:
        return int(eps[0].get("hgdj_ep", 1))
    return 1


# --------------------------------------------------------------------------- #
# 详情解析（引擎 /episodes?series_id=<sid>）
# --------------------------------------------------------------------------- #
async def ensure_resolved(guid: str) -> None:
    _ensure_disk_loaded()
    with _cache_lock:
        rec = _cache["items"].get(guid)
        if rec is None:
            return
        if rec.get("hgdj_resolved") and time.time() - rec.get("hgdj_last_try", 0.0) < HGDJ_DETAIL_TTL:
            return
        rec["hgdj_last_try"] = time.time()
        sid = rec.get("hgdj_sid")
    if sid is None:
        return
    _, base, embedded = _cfg()
    if not await _ensure_engine(embedded):
        return
    headers = await _auth_headers(embedded)
    async with _http() as client:
        j = await _get_json(client, f"{base}/episodes?series_id={sid}", headers)
    if not j:
        return
    meta = j.get("meta") or {}
    ep_rows = j.get("episodes") or []
    with _cache_lock:
        rec = _cache["items"].get(guid)
        if rec is None:
            return
        rec["title"] = meta.get("title") or rec.get("title") or ""
        rec["overview"] = meta.get("abstract") or rec.get("overview") or ""
        rec["pic"] = meta.get("cover") or rec.get("pic") or ""
        rec["pic_cms"] = meta.get("cover") or rec.get("pic_cms") or ""
        tags = meta.get("tags") or rec.get("tags") or []
        if isinstance(tags, str):
            tags = [t.strip() for t in tags.split(",") if t.strip()]
        rec["tags"] = tags
        try:
            n = int(meta.get("episode_cnt") or len(ep_rows)
                    or rec.get("episode_cnt") or 0)
        except (TypeError, ValueError):
            n = 0
        rec["episode_cnt"] = n
        eps = []
        for row in ep_rows:
            if not isinstance(row, dict):
                continue
            try:
                ep_no = int(row.get("index") or len(eps) + 1)
            except (TypeError, ValueError):
                ep_no = len(eps) + 1
            eps.append({"name": row.get("title") or f"第{ep_no}集",
                        "hgdj_ep": ep_no, "hgdj_vid": row.get("vid") or ""})
        if not eps:
            eps = [{"name": f"第{i}集", "hgdj_ep": i} for i in range(1, n + 1)]
        rec["eps"] = eps
        rec["hgdj_resolved"] = True
        rec["hgdj_resolved_at"] = time.time()
    _save()
    _prewarm_first_ep(eps, base, headers)


# --------------------------------------------------------------------------- #
# 库刷新（引擎 /latest 最新上架 + 每分类 /browse 分页）
# --------------------------------------------------------------------------- #
async def fetch_library(force: bool = False) -> bool:
    on, base, embedded = _cfg()
    if not on:
        return False
    _ensure_disk_loaded()
    if not force and not _stale() and _cache.get("all_loaded"):
        return True
    if not await _ensure_engine(embedded):
        _log.warning("hgdj fetch_library: engine unavailable")
        return False
    headers = await _auth_headers(embedded)
    recs: dict[str, dict] = {}
    order: list[str] = []

    def _ingest(items: list) -> list[str]:
        sids: list[str] = []
        for raw in items:
            if not isinstance(raw, dict):
                continue
            rec = _raw_rec(raw)
            if not rec.get("hgdj_sid") or not rec.get("title"):
                continue
            with _cache_lock:
                recs[rec["guid"]] = _merge(rec, recs.get(rec["guid"]))
                if rec["guid"] not in order:
                    order.append(rec["guid"])
            sids.append(str(rec["hgdj_sid"]))
        return sids

    stats: dict[str, int] = {}
    async with _http() as client:
        # 最新上架打头（相当于推荐位）：三分类都拉
        for genre in HGDJ_GENRES:
            j = await _get_json(
                client,
                f"{base}/latest?genre={genre}&only_today=false"
                f"&limit={_BROWSE_PAGE_LIMIT}",
                headers)
            stats[f"latest:{genre}"] = len(_ingest((j or {}).get("items") or []))

        max_pages = _BROWSE_MAX_PAGES if (force or total() < 300) else 2

        async def _browse(genre: str) -> None:
            seen: list[str] = []
            offset = 0
            for _page in range(max_pages):
                url = (f"{base}/browse?genre={genre}"
                       f"&limit={_BROWSE_PAGE_LIMIT}")
                if offset > 0 or seen:
                    url += f"&offset={offset}&seen={','.join(seen[-300:])}"
                jp = await _get_json(client, url, headers)
                if not jp:
                    break
                its = jp.get("items") or []
                if not its:
                    break
                seen.extend(_ingest(its))
                stats[f"browse:{genre}"] = len(seen)
                if not jp.get("has_more"):
                    break
                try:
                    offset = int(jp.get("next_offset") or 0)
                except (TypeError, ValueError):
                    break
                if offset <= 0:
                    break

        # 串行翻页 + 间隔：三分类并发打签名接口易触发上游风控
        # （列表能刷、取流空响应），慢一点但稳。已有库时增量刷新
        # （每分类只翻 2 页补新），全量只在空库/强制重建时跑，
        # 免得每 6 小时一轮几十个签名请求拖卡整机。
        for genre in HGDJ_GENRES:
            await _browse(genre)
            await asyncio.sleep(0.5)

    if not recs:
        _log.warning("hgdj fetch_library: engine returned no items, keep old cache")
        return False
    with _cache_lock:
        # 合并到既有缓存（保留已解析详情）
        for g, rec in recs.items():
            _cache["items"][g] = _merge(rec, _cache["items"].get(g))
        # 重新排序：既有 order 优先，新追加在末尾（不破坏既有顺序）
        new_order = list(_cache.get("order", []))
        for g in order:
            if g not in new_order:
                new_order.append(g)
        _cache["order"] = new_order
        _cache["ts"] = time.time()
        _cache["all_loaded"] = True
    _save(force=True)
    global _last_fetch_stats
    _last_fetch_stats = {"ts": time.time(), "total": len(order), **stats}
    _log.info("hgdj library loaded: %s series %s", len(order), stats)
    return True


def kick_refresh(force: bool = False) -> None:
    """非阻塞触发库加载（mediadb 列表/管理页开关调用）。

    开关关：停内嵌引擎。开关开且库为空/过期（或 force）：后台拉库。
    无运行中事件循环时静默跳过（下次请求再触发）。
    """
    global _refreshing
    on, _base, embedded = _cfg()
    if not on:
        if embedded:
            hongguo_engine.stop()
        return
    _ensure_disk_loaded()
    if _refreshing:
        return
    if not force and total() > 0 and not _stale() and _cache.get("all_loaded"):
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("hgdj kick_refresh: no running loop", exc_info=True)
        return
    _refreshing = True

    async def _run() -> None:
        global _refreshing
        try:
            await fetch_library(force=force)
        except (httpx.HTTPError, OSError, ValueError):
            _log.warning("hgdj background refresh failed", exc_info=True)
        finally:
            _refreshing = False

    loop.create_task(_run())


# --------------------------------------------------------------------------- #
# 媒体库卡片 / 元数据
# --------------------------------------------------------------------------- #
def lib_info() -> dict:
    covers = cached_posters(12)
    n = total()
    return {
        "guid": HGDJ_LIB_GUID,
        "name": HGDJ_LIB_NAME,
        "title": HGDJ_LIB_NAME,
        "category": "TV",
        "dir_list": [],
        "lan": "zh-CN",
        "auto_scrap_subtitle": 0,
        "include_adult": False,
        "subtitle_lan": "zh-CN",
        "poster": covers[0] if covers else "",
        "poster_type": 0,
        "posters": covers,
        "view_type": 0,
        "refresh_disabled": True,
        "id": 0,
        "number_of_episodes": n,
        "number_of_seasons": 1,
        "season_number": 0,
        "episode_number": 0,
        "can_play": 1,
        "ancestor_guid": "",
        "ancestor_category": "TV",
        "media_stream": {
            "resolutions": ["1080p"],
            "audio_type": ["Stereo"],
            "color_range_type": ["SDR"],
        },
        "isDirectLinkEnabled": 1,
    }


def series_card(guid: str) -> dict:
    rec = _cache["items"].get(guid) or {}
    covers = [rec.get("pic_cms") or ""] if rec.get("pic_cms") else []
    n = len(rec.get("eps") or [])
    if n == 0:
        try:
            n = int(rec.get("episode_cnt") or 0)
        except (TypeError, ValueError):
            n = 0
    return {
        "guid": guid,
        "title": rec.get("title") or "",
        "type": "TV",
        "category": "TV",
        "poster": covers[0] if covers else "",
        "posters": covers,
        "poster_type": 0,
        "overview": rec.get("overview") or "",
        "number_of_episodes": n,
        "number_of_seasons": 1,
        "season_number": 0,
        "episode_number": 0,
        "can_play": 0,
        "ancestor_guid": HGDJ_LIB_GUID,
        "ancestor_name": HGDJ_LIB_NAME,
        "ancestor_category": "TV",
        "isDirectLinkEnabled": 1,
    }


def episode_card(guid: str, series_guid: str, ep: int, title: str) -> dict:
    return {
        "guid": guid,
        "title": title,
        "type": "Episode",
        "category": "TV",
        "poster": poster_of(series_guid),
        "posters": [poster_of(series_guid)] if poster_of(series_guid) else [],
        "poster_type": 0,
        "season_number": 1,
        "episode_number": ep,
        "number_of_seasons": 1,
        "number_of_episodes": 0,
        "can_play": 1,
        "ancestor_guid": season_guid_of(series_guid),
        "ancestor_name": "第1季",
        "ancestor_category": "TV",
        "parent_guid": season_guid_of(series_guid),
        "parent_title": "第1季",
        "isDirectLinkEnabled": 1,
    }


# --------------------------------------------------------------------------- #
# 播放合成（云盘直连类型，绕过 -99985）
# --------------------------------------------------------------------------- #
def abs_url(path: str, headers: dict[str, str]) -> str:
    """按请求头重建绝对 URL（飞牛端要把 play_link 当绝对直链访问）。"""
    host = (headers.get("x-forwarded-host")
            or headers.get("host")
            or "127.0.0.1:5666")
    proto = (headers.get("x-forwarded-proto")
             or ("https" if ":5667" in host or host.startswith("https") else "http"))
    if "://" not in host:
        default_port = "5667" if proto == "https" else "5666"
        if ":" not in host.split("/")[0]:
            host = f"{host}:{default_port}"
    if "://" in host:
        base = host
    else:
        base = f"{proto}://{host}"
    return base.rstrip("/") + path


def _direct(series_guid: str, ep: int, headers: dict[str, str]) -> str:
    return abs_url(f"{ONLINE_PREFIX}/hgdj/{series_guid}.mp4?ep={ep}", headers)


def synth_stream(guid: str, rec: dict, headers: dict[str, str]) -> dict:
    ep = episode_num(rec)
    sid = rec.get("hgdj_sid")
    direct = _direct(guid, ep, headers)
    vg = "onv" + guid[2:][:29]
    ag = "ona" + guid[2:][:29]
    mg = media_guid_of(guid, ep)
    return {
        "files": [
            {
                "media_guid": mg,
                "path": direct,
                "file_name": f"{rec.get('title', '')} 第{ep}集.mp4",
                "size": 0,
                "timestamp": 0,
                "type": 1,
                "sort_num": 0,
                "can_play": 1,
                "play_error": "",
            }
        ],
        "video_streams": [
            {
                "media_guid": mg,
                "title": "",
                "guid": vg,
                "resolution_type": "1080p",
                "color_range_type": "SDR",
                "codec_name": "hevc",
                "codec_type": "video",
                "width": 1080,
                "height": 1920,
                "bitrate": 0,
                "frame_rate": 0,
                "aspect_ratio": "9:16",
                "wrapper": "MP4",
                "is_bluray": False,
            }
        ],
        "audio_streams": [],
        "subtitle_streams": [],
        "play_link": direct,
        "qualities": [
            {
                "bitrate": 0,
                "resolution": "1080p",
                "progressive": True,
                "is_m3u8": False,
                "url": direct,
            }
        ],
        "cloud_storage_info": {"cloud_storage_type": 2},
        "isDirectLinkEnabled": 1,
        "audio_guid": ag,
        "video_guid": vg,
    }


def synth_play(guid: str, rec: dict, headers: dict[str, str]) -> dict:
    ep = episode_num(rec)
    direct = _direct(guid, ep, headers)
    vg = "onv" + guid[2:][:29]
    ag = "ona" + guid[2:][:29]
    mg = media_guid_of(guid, ep)
    return {
        # 网页播放器靠 guid/item 进播放页，缺了路由变 /v/video/undefined。
        "guid": episode_guid_of(guid, ep),
        "grand_guid": guid,
        "parent_guid": season_guid_of(guid),
        "type": "Episode",
        "duration": int(rec.get("duration") or 0),
        "play_config": {},
        "direct_link_audio_index": -1,
        "item": {
            "guid": episode_guid_of(guid, ep),
            "title": rec.get("title", ""),
            "tv_title": rec.get("title", ""),
            "type": "Episode",
            "season_number": 1,
            "episode_number": ep,
            "parent_guid": season_guid_of(guid),
            "ancestor_guid": HGDJ_LIB_GUID,
            "ancestor_name": HGDJ_LIB_NAME,
            "poster": rec.get("pic_cms") or "",
            "posters": [rec["pic_cms"]] if rec.get("pic_cms") else [],
            "can_play": 1,
            "media_guid": mg,
            "video_guid": vg,
        },
        "audio_guid": ag,
        "audio_index": -1,
        "hls_time": 6,
        "is_subtitle_external": 0,
        "media_guid": mg,
        "play_link": direct,
        "subtitle_guid": "",
        "subtitle_index": -1,
        "subtitle_link": "",
        "video_guid": vg,
        "video_index": 0,
        "wrapper": "MP4",
        "non_fatal_errno": None,
        "video_encoder": "",
        "not_supported_resolution": "",
        "supported_highest_resolution": "",
        "item_guid": guid,
        "title": rec.get("title", ""),
        "ts": int(time.time()),
        "cloud_storage_info": {"cloud_storage_type": 2},
        "isDirectLinkEnabled": 1,
        "qualities": [
            {
                "bitrate": 0,
                "resolution": "1080p",
                "progressive": True,
                "is_m3u8": False,
                "url": direct,
            }
        ],
    }


def media_url(series_guid: str, ep: int) -> str:
    """引擎直接播放流地址（不经过本插件代理；内嵌模式需另带 x-api-key）。"""
    _, base, _embedded = _cfg()
    return f"{base}/stream?series_id={series_guid and _sid_of(series_guid)}&ep={ep}"


def _sid_of(series_guid: str) -> Any:
    rec = _cache["items"].get(series_guid) or {}
    return rec.get("hgdj_sid")


# --------------------------------------------------------------------------- #
# 代理：GET {ONLINE_PREFIX}/hgdj/{guid}.mp4?ep=N -> 引擎 /stream?series_id&ep
# --------------------------------------------------------------------------- #
async def proxy_media(guid: str, ep: int, req_headers: dict[str, str]):
    """返回 (status_code, headers_dict, byte_iterator) 供 StreamingResponse 使用。

    引擎 /stream 支持 Range（用于拖拽），这里透传 Range 头；首次播放
    需等引擎下载+解密落盘，超时给足 240 秒。
    """
    _ensure_disk_loaded()
    if guid.startswith("hgdj-ep:"):
        guid = guid[len("hgdj-ep:"):].rsplit(":", 1)[0]
    with _cache_lock:
        rec = _cache["items"].get(guid)
        sid = rec.get("hgdj_sid") if rec else None
    if sid is None:
        _last_play.update(ts=time.time(), ok=False,
                          detail=f"播放代理找不到剧目 guid={guid[:40]}（404）")
        return 404, {}, None
    _, base, embedded = _cfg()
    if not await _ensure_engine(embedded):
        return 502, {}, None
    url = f"{base}/stream?series_id={sid}&ep={ep}"
    fwd = await _auth_headers(embedded)
    for h in ("range", "user-agent", "referer"):
        if h in req_headers:
            fwd[h] = req_headers[h]
    # httpx.Timeout 没有 sock_read 参数（旧代码写错，proxy_media 一调用
    # 就 TypeError，播放器只看到转圈）；read 给足首集下载+解密时间。
    client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=10, read=600, write=60, pool=60),
        trust_env=False, follow_redirects=True)
    try:
        r = await client.send(client.build_request("GET", url, headers=fwd), stream=True)
    except httpx.HTTPError as e:
        _log.warning("hgdj proxy_media failed: ep=%s %s", ep, type(e).__name__)
        _last_play.update(ts=time.time(), ok=False,
                          detail=f"引擎取流失败：{type(e).__name__}")
        await client.aclose()
        return 502, {}, None
    _last_play.update(ts=time.time(), ok=r.status_code < 400,
                      detail=f"引擎 /stream 返回 HTTP {r.status_code}")

    async def _gen():
        try:
            async for chunk in r.aiter_raw():
                yield chunk
        finally:
            await r.aclose()
            await client.aclose()

    out_headers = {}
    for k, v in r.headers.items():
        lk = k.lower()
        if lk in ("content-type", "content-length", "content-range",
                  "accept-ranges", "cache-control", "etag", "last-modified"):
            out_headers[k] = v
    out_headers.setdefault("Content-Type", "video/mp4")
    return r.status_code, out_headers, _gen()


# --------------------------------------------------------------------------- #
# 搜索并入
# --------------------------------------------------------------------------- #
def search_items(kw: str, limit: int = 20) -> list[dict]:
    """仅查本地已缓存标题（不再额外打 upstream）。返回 series_card 列表。"""
    _ensure_disk_loaded()
    kw = (kw or "").strip().lower()
    if not kw:
        return []
    out: list[dict] = []
    for g in _cache.get("order", []):
        rec = _cache["items"].get(g)
        if not rec:
            continue
        title = (rec.get("title") or "").lower()
        if kw in title:
            out.append(series_card(g))
            if len(out) >= limit:
                break
    return out


def _prewarm_first_ep(eps: list, base: str, headers: dict) -> None:
    """详情页打开即后台预热第 1 集解密，点播放时尽量已落盘。"""
    vid = ""
    for row in eps:
        if isinstance(row, dict) and row.get("hgdj_vid"):
            vid = str(row["hgdj_vid"])
            break
    if not vid:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _run() -> None:
        try:
            async with _http() as client:
                await client.get(f"{base}/prewarm?vid={vid}",
                                 headers=headers, timeout=10)
        except httpx.HTTPError:
            _log.debug("hgdj prewarm failed", exc_info=True)

    loop.create_task(_run())


async def diagnose() -> list[dict]:
    """红果环境全通检测：引擎层 + 上游列表/剧集/取流三段实测。"""
    checks = await hongguo_engine.diagnose()
    on, base, embedded = _cfg()
    checks.insert(0, {"name": "红果开关", "ok": on,
                      "detail": "已启用" if on else "未启用（先打开开关）"})
    if total() == 0:
        kick_refresh()
    checks.append({"name": "库内片单", "ok": total() > 0,
                   "detail": f"{total()} 部"
                   + (f"，最近建库 {_last_fetch_stats}" if _last_fetch_stats else "")})
    if _last_play:
        checks.append({"name": "最近播放", "ok": bool(_last_play.get("ok")),
                       "detail": str(_last_play.get("detail") or "")})
    # 库权限自检：列表能看但点播「没有访问权限」多半是这里——
    # 子账号白名单里没有 hgdj，或未配置账号默认不可见且身份识别不出。
    try:
        import config as _cfgmod
        _hidden = "hgdj" in (_cfgmod.config.read("lib_hidden", []) or [])
        _acl = _cfgmod.config.read("lib_acl", {}) or {}
        _default_vis = bool(_cfgmod.config.read("acl_default_visible", True))
        _missing = [g for g, allow in _acl.items()
                    if isinstance(allow, (list, set)) and "hgdj" not in allow]
        _acl_ok = not _hidden and not _missing and _default_vis
        _detail = (f"全局隐藏={_hidden}，未配置账号默认可见={_default_vis}，"
                   f"已配置账号 {len(_acl)} 个，其中未授权红果 {len(_missing)} 个")
        if not _acl_ok:
            _detail += ("；去管理页「子账号授权」给账号勾上红果剧场，"
                        "或把未配置账号默认改回可见")
        checks.append({"name": "库权限", "ok": _acl_ok, "detail": _detail})
    except Exception as e:  # noqa: BLE001 诊断不抛
        checks.append({"name": "库权限", "ok": False,
                       "detail": f"读取失败：{type(e).__name__}: {e}"})
    if not on:
        return checks
    if not await _ensure_engine(embedded):
        checks.append({"name": "上游列表接口", "ok": False,
                       "detail": "引擎未运行，无法实测（先看上面哪项红）"})
        return checks
    headers = await _auth_headers(embedded)
    async with _http() as client:
        j = await _get_json(
            client, f"{base}/latest?genre=short_play&only_today=false&limit=5",
            headers, timeout=30)
        items = (j or {}).get("items") or []
        checks.append({"name": "上游列表接口", "ok": bool(items),
                       "detail": f"/latest 返回 {len(items)} 条" if items
                       else "/latest 空响应（上游风控/签名失效）"})
        sid = ""
        if items and isinstance(items[0], dict):
            sid = str(items[0].get("series_id") or "")
        if not sid:
            with _cache_lock:
                for rec in _cache["items"].values():
                    if rec.get("hgdj_sid"):
                        sid = str(rec["hgdj_sid"])
                        break
        vid = ""
        if sid:
            je = await _get_json(client, f"{base}/episodes?series_id={sid}",
                                 headers, timeout=30)
            eps = (je or {}).get("episodes") or []
            if eps and isinstance(eps[0], dict):
                vid = str(eps[0].get("vid") or "")
            checks.append({"name": "上游剧集接口", "ok": bool(eps),
                           "detail": f"/episodes 返回 {len(eps)} 集" if eps
                           else "/episodes 空响应"})
        if vid:
            jv = await _get_json(client, f"{base}/video_url?vid={vid}",
                                 headers, timeout=30)
            ok = bool(jv and (jv.get("url") or jv.get("video_url")))
            codec = str((jv or {}).get("codec") or "")
            playable = (jv or {}).get("playable")
            detail = "能拿到播放直链" if ok else (
                "取不到直链：上游按出口 IP/请求特征收紧时整批空响应，"
                "列表正常但播不了就是这个；等冷却或换出口再试")
            if codec:
                detail += f"（编码 {codec}"
                detail += "，仅 BVC2 时播放器可能解不了）" if playable is False else "）"
            checks.append({"name": "上游取流接口",
                           "ok": ok and playable is not False,
                           "detail": detail})
    # 真流探测：走与播放器完全相同的 proxy_media 路径拉首集前 64KB，
    # 区分「接口通」与「真能出画面字节」。
    first_guid = ""
    with _cache_lock:
        for g in _cache.get("order") or []:
            if (_cache["items"].get(g) or {}).get("hgdj_sid"):
                first_guid = g
                break
    if first_guid:
        started = time.monotonic()
        try:
            status, hdrs, gen = await asyncio.wait_for(
                proxy_media(first_guid, 1, {"range": "bytes=0-65535"}),
                timeout=120)
            got = 0
            if gen is not None:
                async for chunk in gen:
                    got += len(chunk)
                    if got >= 65536:
                        break
                await gen.aclose()
            elapsed = time.monotonic() - started
            checks.append({
                "name": "首集真流探测", "ok": status in (200, 206) and got > 0,
                "detail": f"proxy_media HTTP {status}，收到 {got} 字节，"
                          f"耗时 {elapsed:.1f}s，Content-Type "
                          f"{hdrs.get('Content-Type') or hdrs.get('content-type') or '?'}"})
        except asyncio.TimeoutError:
            checks.append({"name": "首集真流探测", "ok": False,
                           "detail": "120 秒内没出首字节：首集下载+解密太慢"
                                     "或卡住（看引擎日志尾）"})
        except Exception as e:  # noqa: BLE001 诊断不抛
            checks.append({"name": "首集真流探测", "ok": False,
                           "detail": f"探测异常：{type(e).__name__}: {e}"})
    tail = hongguo_engine.log_tail()
    if tail:
        checks.append({"name": "引擎日志尾", "ok": True,
                       "detail": " | ".join(tail)})
    return checks


def record_play(ok: bool, detail: str) -> None:
    """播放路由入口记录（被 ACL 拦/没进代理也能在诊断里看到）。"""
    _last_play.update(ts=time.time(), ok=ok, detail=detail)


def cached_rec(series_guid: str) -> dict | None:
    """同步读缓存 rec（收藏元信息等不便 await 的场合）。"""
    _ensure_disk_loaded()
    with _cache_lock:
        rec = _cache["items"].get(series_guid)
        return dict(rec) if rec else None
