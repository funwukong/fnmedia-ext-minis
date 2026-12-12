#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
通用媒体解析框架 —— 统一 HTTP 服务
====================================
对外提供三类入口，背后由可插拔 driver 支撑，站点差异全部在 sites/*.json：

1. 飞牛影视/TVBox 苹果CMS（每站点独立路径，可单独订阅）：
   GET /s/<site>/provide/vod/at/json?ac=list|detail&t=&pg=&wd=&ids=
2. 通用解析端点（TVBox/第三方播放器/脚本）：
   GET /parse?site=<id>&id=<media>&ep=<ref>          -> 302 到真实流
   GET /parse.m3u8?site=<id>&id=<media>&ep=<ref>     -> 直出 m3u8 文本
3. 海报代理（自动按 driver 解密）：
   GET /img/<site>?u=<原始海报URL>
另：GET /subscription.json 生成包含全部启用站点的 TVBox 订阅。
"""
from __future__ import annotations

import inspect
import json
import mimetypes
import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from resolver import registry
from resolver.base import DriverError

def _resolve_stream(driver, media_id: str, play_ref: str, mode: str = "") -> dict:
    """调驱动解析播放地址；支持 mode 的驱动（当前只有红果容器）透传给内核。

    浏览器等无 HEVC 解码的客户端需要服务端转 H.264（mode=hls），其它驱动
    的 resolve_stream 只有两个参数，这里按签名决定是否传，避免 TypeError。
    """
    mode = str(mode or "").strip().lower()
    if mode not in ("hls", "tc"):
        return driver.resolve_stream(media_id, play_ref)
    try:
        params = inspect.signature(driver.resolve_stream).parameters
    except (TypeError, ValueError):
        params = {}
    if "mode" in params:
        return driver.resolve_stream(media_id, play_ref, mode=mode)
    return driver.resolve_stream(media_id, play_ref)

try:
    from resolver.dx150_client import http_get_bytes
except ModuleNotFoundError:
    # 独立红果运行环境不强制安装 cryptography；海报仍可用标准库获取。
    def http_get_bytes(url: str, timeout: float = 20.0, headers: dict | None = None) -> bytes:
        req = urllib.request.Request(
            url, headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()

HOST = os.environ.get("MR_HOST", "0.0.0.0")
PORT = int(os.environ.get("MR_PORT", "18821"))
# 未设置 MR_PUBLIC_BASE 时按请求 Host 生成；这里仅作无 Host 时的安全回退。
PUBLIC_BASE = os.environ.get("MR_PUBLIC_BASE", "http://127.0.0.1:18821")
# 旧版根级兼容路径默认指向的站点
DEFAULT_SITE = os.environ.get("MR_DEFAULT_SITE", "hghub")

# /seg 只接受由本进程改写清单时签发的随机句柄。目标 URL 不暴露给客户端，
# 且每个句柄同时绑定站点、最终清单源站和资源类型，不能变成任意 URL 转发器。
_PROXY_TTL = 3600.0
_PROXY_LIMIT = 8192
_PROXY_LOCK = threading.Lock()
_PROXY_TARGETS: OrderedDict[str, dict] = OrderedDict()
_URI_ATTR = re.compile(r'URI="([^"]+)"')
_CONTENT_RANGE = re.compile(r"^bytes\s+(\d+)-(\d+)/(\d+|\*)$", re.I)

# 部分上游（黄果 dx150）的海报地址带只有约 2 小时有效期的签名 auth_key。
# 任何把该地址缓存下来的调用方（fnmedia 目录、TVBox、浏览器）都必然在签名过期
# 后拿到空封面。这里给这类 driver 签发「按影片 id 取海报」的稳定地址，由本进程
# 在每次请求时重新解签，缓存方永久有效。
_POSTER_TTL = 1800.0
_POSTER_LIMIT = 4096
_POSTER_LOCK = threading.Lock()
_POSTER_URLS: "OrderedDict[str, tuple[float, str]]" = OrderedDict()


def _base_url(handler) -> str:
    configured = os.environ.get("MR_PUBLIC_BASE", "").strip()
    if configured:
        return configured.rstrip("/")
    headers = getattr(handler, "headers", {}) or {}
    host = (headers.get("X-Forwarded-Host") or headers.get("Host") or "").split(",")[0].strip()
    if not host:
        return PUBLIC_BASE.rstrip("/")
    scheme = (headers.get("X-Forwarded-Proto") or "http").split(",")[0].strip()
    if scheme not in ("http", "https"):
        scheme = "http"
    return f"{scheme}://{host}"


def _poster(driver, site_id: str, url: str, base: str = PUBLIC_BASE,
            vid: str = "") -> str:
    """生成 CMS 里的 vod_pic。

    driver 声明 poster_by_id 时（上游海报是短期签名地址）改用稳定的按 id 地址，
    由 /poster/<site>/<id> 在请求时重新解签，避免缓存下来的签名过期变成空封面。
    """
    if getattr(driver, "poster_by_id", False) and vid:
        return f"{base}/poster/{site_id}/{urllib.parse.quote(str(vid), safe='')}"
    if not url:
        return ""
    if getattr(driver, "poster_needs_proxy", True):
        return f"{base}/img/{site_id}?u={urllib.parse.quote(url, safe='')}"
    return url


def _poster_target(driver, site_id: str, vid: str, refresh: bool = False) -> str:
    """按影片 id 取当前有效的海报签名地址（带短 TTL 内存缓存）。"""
    key = f"{site_id}|{vid}"
    now = time.time()
    if not refresh:
        with _POSTER_LOCK:
            hit = _POSTER_URLS.get(key)
            if hit and hit[0] > now:
                return hit[1]
    detail = driver.detail(str(vid))
    url = getattr(detail, "poster", "") or ""
    if not url:
        raise DriverError("该影片没有可用海报")
    with _POSTER_LOCK:
        _POSTER_URLS[key] = (time.time() + _POSTER_TTL, url)
        _POSTER_URLS.move_to_end(key)
        while len(_POSTER_URLS) > _POSTER_LIMIT:
            _POSTER_URLS.popitem(last=False)
    return url


def _card_episode_count(card) -> int:
    """列表卡的总集数；缺省为单集。用于 CMS 选集展开，而非展示备注。"""
    extra = getattr(card, "extra", None) or {}
    for key in ("total_episodes", "episode_count"):
        try:
            n = int(extra.get(key) or 0)
        except (TypeError, ValueError):
            continue
        if n > 0:
            # 防止异常上游数量制造超大 CMS 响应；完整详情仍可按需获取。
            return min(n, 1000)
    return 1


def _card_to_cms(driver, site_id: str, c, base: str = PUBLIC_BASE) -> dict:
    vid = c.id
    out = {
        "vod_id": vid,
        "vod_name": c.title,
        "vod_pic": _poster(driver, site_id, c.poster, base, vid),
        "vod_remarks": c.remarks,
        "vod_score": c.score,
        "vod_year": "",
        "vod_area": "",
        "type_name": c.type_name,
        "vod_content": c.intro,
    }
    if vid:
        out["vod_play_from"] = driver.name
        # 多集剧必须在列表阶段就给出全部选集：fnmedia 仅在播放条目数
        # 大于 1 时识别为 TV；写死第1集会把整部作品误判成单集电影。
        episodes = range(1, _card_episode_count(c) + 1)
        suffix = getattr(driver, "stream_suffix", ".m3u8")
        out["vod_play_url"] = "#".join(
            f"第{ep}集${base}/s/{site_id}/play/{vid}/{ep}{suffix}"
            for ep in episodes)
    return out


def _detail_to_cms(driver, site_id: str, det, base: str = PUBLIC_BASE) -> dict:
    names = [ep.title for ep in det.episodes]
    suffix = getattr(driver, "stream_suffix", ".m3u8")
    urls = [f"{base}/s/{site_id}/play/{det.id}/{urllib.parse.quote(ep.play_ref, safe='')}{suffix}"
            for ep in det.episodes]
    return {
        "vod_id": det.id,
        "vod_name": det.title,
        "vod_pic": _poster(driver, site_id, det.poster, base, det.id),
        "type_name": det.type_name,
        "vod_year": det.year,
        "vod_content": det.intro,
        "vod_score": det.score,
        "vod_actor": det.actor,
        "vod_remarks": det.remarks,
        "vod_play_from": driver.name,
        "vod_play_url": "#".join(f"{n}${u}" for n, u in zip(names, urls)),
    }


def _header(headers, name: str, default: str = "") -> str:
    for key, value in (headers or {}).items():
        if str(key).lower() == name.lower():
            return str(value)
    return default


def _looks_html(body: bytes) -> bool:
    prefix = body[:512].lstrip().lower()
    return prefix.startswith((b"<!doctype html", b"<html", b"<head", b"<body"))


def _looks_json(body: bytes) -> bool:
    """仅把完整 UTF-8 JSON 对象/数组当错误体，避免误伤二进制 key。"""
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return False
    if not text.lstrip().startswith(("{", "[")):
        return False
    try:
        json.loads(text)
    except (TypeError, ValueError):
        return False
    return True


def _playlist_text(body: bytes) -> str:
    if _looks_html(body):
        raise DriverError("上游以成功状态返回 HTML，已拒绝作为 HLS 清单")
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise DriverError("HLS 清单不是有效 UTF-8") from exc
    lines = text.splitlines()
    if not lines or lines[0] != "#EXTM3U":
        raise DriverError("上游返回的不是有效 HLS 清单")
    return text


def _origin(url: str) -> tuple[str, str, int]:
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    except ValueError as exc:
        raise DriverError("媒体地址端口无效") from exc
    if (parsed.scheme.lower() not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.password is not None):
        raise DriverError("媒体代理仅允许无内嵌凭据的 HTTP(S) 地址")
    return parsed.scheme.lower(), parsed.hostname.lower(), port


def _host_in_suffixes(host: str, suffixes: tuple[str, ...]) -> bool:
    """按 DNS 标签边界匹配域名，避免 evil-qnlycc.cn 冒用 qnlycc.cn。"""
    host = (host or "").lower().rstrip(".")
    if not host or not suffixes:
        return False
    return any(host == suffix or host.endswith("." + suffix) for suffix in suffixes)


def _media_policy(driver) -> tuple[bool, tuple[str, ...]]:
    """站点允许的媒体源。跨 CDN 必须显式声明；未声明即严格同源。"""
    conf = getattr(driver, "conf", None) or {}
    cross = conf.get("media_cross_origin")
    if cross is None:
        cross = getattr(driver, "media_cross_origin", False)
    suffixes = conf.get("media_origin_suffixes")
    if suffixes is None:
        suffixes = getattr(driver, "media_origin_suffixes", ())
    clean: list[str] = []
    for item in suffixes if isinstance(suffixes, (list, tuple)) else ():
        text = str(item).strip().lower().lstrip(".")
        # 只接受真实域名后缀，拒绝 TLD/路径/端口形式，防止白名单退化成开放代理。
        if text and "." in text and "/" not in text and ":" not in text and " " not in text:
            clean.append(text)
    return bool(cross), tuple(clean)


def _resolve_media_target(uri: str, base_url: str, origin: tuple[str, str, int],
                          policy: tuple[bool, tuple[str, ...]] | None = None) -> str:
    """解析清单内资源；跨源仅在站点声明的媒体域族内允许。"""
    if not uri or "\x00" in uri:
        raise DriverError("HLS 清单包含空资源地址")
    target = urllib.parse.urljoin(base_url, uri)
    target_origin = _origin(target)
    if target_origin == origin:
        return target
    cross, suffixes = policy or (False, ())
    if cross and _host_in_suffixes(target_origin[1], suffixes):
        return target
    raise DriverError("HLS 资源不在允许的媒体源内，已拒绝代理")


def _target_allowed(target: tuple[str, str, int], origin: tuple[str, str, int],
                    policy: tuple[bool, tuple[str, ...]] | None) -> bool:
    if target == origin:
        return True
    cross, suffixes = policy or (False, ())
    return bool(cross) and _host_in_suffixes(target[1], suffixes)


def _resource_kind(uri: str, default: str = "segment") -> str:
    path = urllib.parse.urlsplit(uri).path.lower()
    return "playlist" if path.endswith(".m3u8") else default


def _register_proxy(site_id: str, target: str, origin: tuple[str, str, int],
                    kind: str, headers: dict | None = None,
                    policy: tuple[bool, tuple[str, ...]] | None = None) -> str:
    now = time.time()
    token = secrets.token_urlsafe(18)
    with _PROXY_LOCK:
        expired = [key for key, item in _PROXY_TARGETS.items() if item["expires"] <= now]
        for key in expired:
            _PROXY_TARGETS.pop(key, None)
        while len(_PROXY_TARGETS) >= _PROXY_LIMIT:
            _PROXY_TARGETS.popitem(last=False)
        _PROXY_TARGETS[token] = {
            "site_id": site_id, "url": target, "origin": origin, "kind": kind,
            "headers": dict(headers or {}), "expires": now + _PROXY_TTL,
            # 签发时的媒体源策略：后续 /seg 与嵌套清单沿用，不随配置漂移。
            "policy": tuple(policy or (False, ())),
        }
    return token


def _rewrite_manifest(body: bytes, base_url: str, handler, site_id: str,
                      origin: tuple[str, str, int] | None = None,
                      request_headers: dict | None = None,
                      policy: tuple[bool, tuple[str, ...]] | None = None) -> bytes:
    """重写媒体/主清单内的 variant、key、init 与分片，全部经受控 /seg。

    policy 由 driver 声明：默认严格同源；天然跨 CDN 的协议可放行自有域族。
    """
    text = _playlist_text(body)
    origin = origin or _origin(base_url)

    def proxy_url(uri: str, kind: str) -> str:
        target = _resolve_media_target(uri, base_url, origin, policy)
        token = _register_proxy(site_id, target, _origin(target), kind,
                                request_headers, policy)
        return f"{_base_url(handler)}/s/{site_id}/seg/{token}"

    output = []
    for raw_line in text.splitlines(keepends=True):
        ending = "\r\n" if raw_line.endswith("\r\n") else (
            "\n" if raw_line.endswith("\n") else "")
        line = raw_line[:-len(ending)] if ending else raw_line
        stripped = line.strip()
        if not stripped:
            output.append(raw_line)
            continue
        if stripped.startswith("#"):
            upper = stripped.upper()
            if "URI=" in upper:
                def replace(match):
                    kind = ("init" if upper.startswith("#EXT-X-MAP:")
                            else "key" if upper.startswith(("#EXT-X-KEY:", "#EXT-X-SESSION-KEY:"))
                            else _resource_kind(match.group(1)))
                    return f'URI="{proxy_url(match.group(1), kind)}"'
                line = _URI_ATTR.sub(replace, line)
        else:
            leading = line[:len(line) - len(line.lstrip())]
            trailing = line[len(line.rstrip()):]
            line = leading + proxy_url(stripped, _resource_kind(stripped)) + trailing
        output.append(line + ending)
    return "".join(output).encode("utf-8")


def _fetch(url: str, *, headers: dict | None = None, timeout: float = 30.0) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return {"body": response.read(), "status": int(response.status),
                    "headers": dict(response.headers.items()), "url": response.geturl()}
    except urllib.error.HTTPError as exc:
        return {"body": exc.read(), "status": int(exc.code),
                "headers": dict(exc.headers.items()), "url": exc.geturl()}
    except Exception as exc:
        # 不把带签名参数的上游 URL 回显给客户端。
        raise DriverError(f"媒体上游请求失败：{type(exc).__name__}") from exc


def _media_type(url: str, kind: str, upstream_type: str = "") -> str:
    if kind == "playlist":
        return "application/vnd.apple.mpegurl"
    if kind == "key":
        return "application/octet-stream"
    if kind == "init":
        return "video/mp4"
    ext = os.path.splitext(urllib.parse.urlsplit(url).path.lower())[1]
    known = {".m4s": "video/mp4", ".mp4": "video/mp4", ".ts": "video/mp2t",
             ".m2ts": "video/mp2t", ".aac": "audio/aac", ".mp3": "audio/mpeg",
             ".vtt": "text/vtt", ".webvtt": "text/vtt"}
    if ext in known:
        return known[ext]
    guessed = mimetypes.guess_type(urllib.parse.urlsplit(url).path)[0]
    if guessed:
        return guessed
    clean = upstream_type.split(";", 1)[0].strip().lower()
    return clean if clean and clean != "text/html" else "application/octet-stream"


def _validate_upstream(response: dict, kind: str = "") -> None:
    status = response["status"]
    body = response["body"]
    if status not in (200, 206):
        raise DriverError(f"媒体上游返回 HTTP {status}")
    content_type = _header(response["headers"], "Content-Type")
    mime = content_type.split(";", 1)[0].strip().lower()
    subtype = mime.partition("/")[2]
    if _looks_html(body) or "text/html" in content_type.lower():
        raise DriverError("媒体上游返回 HTML，已拒绝")
    if subtype in ("json", "x-json") or subtype.endswith("+json") or _looks_json(body):
        raise DriverError("媒体上游返回 JSON，已拒绝")
    if kind == "playlist":
        _playlist_text(body)
    if status == 206:
        content_range = _header(response["headers"], "Content-Range")
        if not _CONTENT_RANGE.match(content_range):
            raise DriverError("媒体上游 206 缺少有效 Content-Range")


def _send_media(handler, response: dict, body: bytes | None = None,
                content_type: str | None = None) -> None:
    body = response["body"] if body is None else body
    headers = response["headers"]
    status = response["status"]
    handler.send_response(status)
    handler.send_header("Content-Type", content_type or _header(headers, "Content-Type",
                                                                  "application/octet-stream"))
    handler.send_header("Content-Length", str(len(body)))
    content_range = _header(headers, "Content-Range")
    if content_range:
        handler.send_header("Content-Range", content_range)
    accept_ranges = _header(headers, "Accept-Ranges")
    if accept_ranges:
        handler.send_header("Accept-Ranges", accept_ranges)
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.end_headers()
    handler.wfile.write(body)


class Handler(BaseHTTPRequestHandler):
    server_version = "MediaResolver/2.0"

    # ---------- 响应工具 ----------
    def _json(self, obj: dict, status: int = 200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _bytes(self, body: bytes, ctype: str, cache: str = "public, max-age=86400"):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass

    # ---------- 业务 ----------
    def do_GET(self):
        media_request = False
        try:
            parsed = urllib.parse.urlparse(self.path)
            path, qs = parsed.path, urllib.parse.parse_qs(parsed.query)
            media_request = bool(
                re.match(r"^/s/[A-Za-z0-9_\-]+/(?:play/|seg/)", path)
                or re.match(r"^/poster/[A-Za-z0-9_\-]+/[A-Za-z0-9_\-]+$", path)
                or re.match(r"^/play/\d+/\d+\.m3u8$", path)
                or path in ("/parse", "/parse.m3u8")
            )

            # 根：健康检查 + 站点清单
            if path in ("/", "/health", "/sites"):
                return self._json({"ok": True, "sites": registry.list_sites()})

            # 聚合订阅
            if path in ("/subscription.json", "/tvbox.json"):
                return self._subscription()

            # 稳定海报（按影片 id）：/poster/<site>/<vid>
            m = re.match(r"^/poster/([A-Za-z0-9_\-]+)/([A-Za-z0-9_\-]+)$", path)
            if m:
                return self._poster_image(m.group(1), m.group(2))

            # 海报代理 /img/<site>?u=
            m = re.match(r"^/img/([A-Za-z0-9_\-]+)$", path)
            if m:
                return self._image(m.group(1), qs)
            # 旧版适配器兼容：/cover?u= 等价默认站点 hghub 的海报
            if path == "/cover":
                return self._image(DEFAULT_SITE, qs)

            # 站点命名空间 /s/<site>/...
            m = re.match(r"^/s/([A-Za-z0-9_\-]+)(/.*)?$", path)
            if m:
                return self._site(m.group(1), m.group(2) or "/", qs)

            # 旧版适配器兼容：默认站点 hghub 的根级 CMS/播放路径
            if path in ("/provide/vod/at/json", "/api.php/provide/vod"):
                return self._cms(registry.get_driver(DEFAULT_SITE), DEFAULT_SITE, qs)
            m_legacy_play = re.match(r"^/play/(\d+)/(\d+)\.m3u8$", path)
            if m_legacy_play:
                return self._serve_manifest(
                    registry.get_driver(DEFAULT_SITE), m_legacy_play.group(1),
                    m_legacy_play.group(2))

            # 通用解析 /parse[.m3u8]
            if path in ("/parse", "/parse.m3u8"):
                return self._parse(qs, want_m3u8=path.endswith(".m3u8"))

            return self._json({"error": "not found"}, 404)
        except Exception as e:  # noqa: BLE001
            if media_request:
                # 播放/清单/key/init/segment 的错误不能伪装成 CMS 成功载荷。
                # DriverError 已清理签名 URL；未知异常只暴露类型，避免泄漏上游秘密。
                message = str(e)[:160] if isinstance(e, DriverError) else type(e).__name__
                return self._json({"error": message or "媒体请求失败"}, 502)
            return self._json({"code": 0, "msg": str(e)[:160], "list": []}, 200)

    def _subscription(self):
        base = _base_url(self)
        sites = []
        for s in registry.list_sites():
            sites.append({
                "key": "mr_" + s["id"],
                "name": s["name"],
                "type": 1,
                "api": f"{base}/s/{s['id']}/provide/vod/at/json",
                "searchable": 1, "quickSearch": 1, "filterable": 1,
            })
        self._json({"spider": "", "sites": sites, "lives": [],
                    "parses": [], "flags": ["youxiang"], "wallpapers": []})

    def _poster_image(self, site_id: str, vid: str):
        driver = registry.get_driver(site_id)
        try:
            url = _poster_target(driver, site_id, vid)
            raw = http_get_bytes(url)
        except Exception:  # 签名过期/上游抖动：强制换一张新签名再取一次
            url = _poster_target(driver, site_id, vid, refresh=True)
            raw = http_get_bytes(url)
        img, mime = driver.decode_poster(raw)
        self._bytes(img, mime)

    def _image(self, site_id: str, qs: dict):
        u = (qs.get("u") or [""])[0]
        if not u:
            return self._json({"error": "missing u"}, 400)
        driver = registry.get_driver(site_id)
        raw = http_get_bytes(u)
        img, mime = driver.decode_poster(raw)
        self._bytes(img, mime)

    def _site(self, site_id: str, sub: str, qs: dict):
        driver = registry.get_driver(site_id)

        # 清单签发的受限媒体代理；客户端只拿到随机句柄而非上游 URL。
        m = re.match(r"^/seg/([A-Za-z0-9_\-]+)$", sub)
        if m:
            return self._serve_proxy(site_id, m.group(1))

        # 播放：统一入口按真实 resolve_stream.kind 分发；MP4 保持 302 直放回退。
        m = re.match(r"^/play/(\d+)/(.+)\.(m3u8|mp4)$", sub)
        if m:
            mode = (qs.get("mode") or [""])[0]
            return self._serve_manifest(driver, m.group(1),
                                        urllib.parse.unquote(m.group(2)), mode)

        # 苹果CMS：/s/<site>/provide/vod/at/json
        if "/provide/vod" in sub:
            return self._cms(driver, site_id, qs)
        return self._json({"error": "not found"}, 404)

    def _serve_manifest(self, driver, media_id: str, play_ref: str, mode: str = ""):
        st = _resolve_stream(driver, media_id, play_ref, mode)
        manifest = st["manifest"]
        if st.get("kind") == "hls":
            headers = st.get("headers") or {}
            response = _fetch(manifest, headers=headers)
            _validate_upstream(response, "playlist")
            final_url = response["url"]
            body = _rewrite_manifest(response["body"], final_url, self, driver.site_id,
                                     request_headers=headers,
                                     policy=_media_policy(driver))
            return _send_media(self, response, body, "application/vnd.apple.mpegurl")
        # 非 HLS（MP4 等）：即使 CMS 使用统一 .m3u8 分发入口，也回退真实直链。
        self.send_response(302)
        self.send_header("Location", manifest)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def _serve_proxy(self, site_id: str, token: str):
        with _PROXY_LOCK:
            item = _PROXY_TARGETS.get(token)
            if item:
                _PROXY_TARGETS.move_to_end(token)
                item = dict(item)
        if not item or item["expires"] <= time.time():
            return self._json({"error": "媒体代理句柄不存在或已过期"}, 404)
        if item["site_id"] != site_id:
            return self._json({"error": "媒体代理站点不匹配"}, 403)
        # 每次使用再次校验，后续即使内部状态被污染也不能跨源转发。
        if _origin(item["url"]) != item["origin"]:
            return self._json({"error": "媒体代理源站不匹配"}, 403)
        headers = dict(item["headers"])
        range_header = self.headers.get("Range") if getattr(self, "headers", None) else ""
        if range_header:
            headers["Range"] = range_header
        response = _fetch(item["url"], headers=headers)
        _validate_upstream(response, item["kind"])
        if not _target_allowed(_origin(response["url"]), item["origin"],
                               item.get("policy")):
            raise DriverError("媒体上游重定向到不同源站，已拒绝")
        if item["kind"] == "playlist":
            body = _rewrite_manifest(response["body"], response["url"], self, site_id,
                                     item["origin"], item["headers"],
                                     policy=item.get("policy"))
            return _send_media(self, response, body, "application/vnd.apple.mpegurl")
        ctype = _media_type(item["url"], item["kind"],
                            _header(response["headers"], "Content-Type"))
        return _send_media(self, response, content_type=ctype)

    def _cms(self, driver, site_id: str, qs: dict):
        base = _base_url(self)
        ac = (qs.get("ac") or ["list"])[0]
        pg = int((qs.get("pg") or [1])[0])

        if qs.get("ids"):
            det = driver.detail(qs["ids"][0])
            return self._json({"code": 1, "msg": "success",
                               "list": [_detail_to_cms(driver, site_id, det, base)]})
        if qs.get("wd"):
            page = driver.search(qs["wd"][0], pg)
            return self._json({"code": 1, "msg": "success", **_page_cms(driver, site_id, page, base)})
        tid = (qs.get("t") or [""])[0]
        if tid:
            # 苹果CMS 分类浏览使用 ac=detail&t=<id>，不能落入下方
            # “仅分类元数据”分支，否则独立媒体库永远拿不到分类条目。
            page = driver.category(tid, pg)
        elif ac == "detail":
            return self._json({"code": 1, "msg": "success",
                               "class": [{"type_id": c.id, "type_name": c.name}
                                         for c in driver.categories()], "list": []})
        else:
            page = driver.home(pg)
        out = {"code": 1, "msg": "success",
               "class": [{"type_id": c.id, "type_name": c.name} for c in driver.categories()]}
        out.update(_page_cms(driver, site_id, page, base))
        self._json(out)

    def _parse(self, qs: dict, want_m3u8: bool):
        site_id = (qs.get("site") or [""])[0]
        media_id = (qs.get("id") or [""])[0]
        ep = (qs.get("ep") or ["1"])[0]
        if not site_id or not media_id:
            return self._json({"error": "需要 site 与 id 参数"}, 400)
        driver = registry.get_driver(site_id)
        st = _resolve_stream(driver, media_id, ep, (qs.get("mode") or [""])[0])
        if st.get("kind") == "hls":
            response = _fetch(st["manifest"], headers=st.get("headers") or {})
            _validate_upstream(response, "playlist")
            if want_m3u8:
                body = _rewrite_manifest(response["body"], response["url"], self, site_id,
                                         request_headers=st.get("headers") or {},
                                         policy=_media_policy(driver))
                return _send_media(self, response, body, "application/vnd.apple.mpegurl")
        self.send_response(302)
        self.send_header("Location", st["manifest"])
        self.send_header("Cache-Control", "no-store")
        self.end_headers()


def _page_cms(driver, site_id: str, page, base: str = PUBLIC_BASE) -> dict:
    return {
        "list": [_card_to_cms(driver, site_id, c, base) for c in page.items],
        "page": page.page, "pagecount": page.pagecount,
        "total": page.total, "limit": page.limit,
    }


def main():
    registry.load_site_configs()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"MediaResolver 监听 http://{HOST}:{PORT}  public={PUBLIC_BASE}")
    print(f"订阅: {PUBLIC_BASE}/subscription.json  站点: {[s['id'] for s in registry.list_sites()]}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
