#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""hongguo-web 容器 HTTP driver。

复用 kid941005/hongguo-web 已实现的目录、签名、CENC 解密与 Range 流，
只把其 /api/home|category|search|detail|play 映射为本框架的中性模型。
红果分集 ID 与作品 ID 不同：列表卡的数字集序在 resolve_stream 时先经详情
换算为真实分集 ID，绝不把作品 ID 当作分集 ID 直接播放。
"""
from __future__ import annotations

import json
import re
import urllib.parse
import urllib.request

from ..base import BaseDriver, DriverError
from ..models import Category, Episode, MediaCard, MediaDetail, Page

_UA = "fnmedia-media-resolver/hongguo-web"


class HongguoWebDriver(BaseDriver):
    protocol = "hongguo_web"
    poster_needs_proxy = False
    # CMS 统一从 .m3u8 入口按需解析；真实 HLS 返回重写清单，native MP4
    # 仍由 server 按 resolve_stream.kind 302 到直链，不伪装成清单。
    stream_suffix = ".m3u8"
    direct_stream_suffix = ".mp4"

    def __init__(self, site_id: str, conf: dict):
        super().__init__(site_id, conf)
        self.base = str(conf["base"]).rstrip("/")
        self.source = str(conf.get("source") or "hongguo")
        self.quality = str(conf.get("quality") or "auto")
        self.token = str(conf.get("token") or "")
        self.timeout = float(conf.get("timeout", 30))
        self.page_size = int(conf.get("page_size", 24))
        self._classes: list[Category] | None = None

    def _get(self, path: str, **params) -> dict:
        params = {"source": self.source, **params}
        if self.token:
            params["at"] = self.token
        url = self.base + path + "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={"User-Agent": _UA,
                                                   "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                data = json.loads(r.read().decode("utf-8"))
        except Exception as exc:
            raise DriverError(f"hongguo-web 请求失败 {path}: {exc}") from exc
        if isinstance(data, dict) and data.get("error"):
            raise DriverError(str(data.get("code") or data["error"]))
        if not isinstance(data, dict):
            raise DriverError(f"hongguo-web {path} 返回结构异常")
        return data

    @staticmethod
    def _episode_count(remarks: str) -> int:
        m = re.search(r"(\d+)\s*集", str(remarks or ""))
        return max(1, int(m.group(1))) if m else 1

    def _to_page(self, data: dict, page: int) -> Page:
        items = data.get("items") or []
        cards = []
        for x in items:
            tags = x.get("tags") or []
            cards.append(MediaCard(
                id=str(x.get("id") or ""),
                title=str(x.get("title") or ""),
                poster=str(x.get("cover") or ""),
                remarks=str(x.get("remarks") or ""),
                score=str(x.get("score") or ""),
                type_name="/".join(str(t) for t in tags)[:60],
                intro=str(x.get("desc") or "")[:300],
                extra={"total_episodes": self._episode_count(x.get("remarks"))},
            ))
        current = int(data.get("page") or page)
        has_more = bool(data.get("hasMore"))
        return Page(
            items=cards,
            page=current,
            pagecount=current + 1 if has_more else max(1, current),
            total=int(data.get("total") or max(len(cards), current * self.page_size)),
            limit=len(cards) or self.page_size,
        )

    def categories(self) -> list[Category]:
        if self._classes is None:
            data = self._get("/api/home", page=1)
            self._classes = [Category(str(c.get("id") or ""),
                                      str(c.get("name") or c.get("id") or ""))
                             for c in (data.get("classes") or []) if c.get("id")]
        return list(self._classes)

    def home(self, page: int = 1) -> Page:
        data = self._get("/api/home", page=page)
        if self._classes is None and data.get("classes"):
            self._classes = [Category(str(c.get("id") or ""),
                                      str(c.get("name") or c.get("id") or ""))
                             for c in data["classes"] if c.get("id")]
        return self._to_page(data, page)

    def category(self, cat_id: str, page: int = 1) -> Page:
        return self._to_page(self._get("/api/category", tid=cat_id, page=page), page)

    def search(self, keyword: str, page: int = 1) -> Page:
        return self._to_page(self._get("/api/search", q=keyword, page=page), page)

    def detail(self, media_id: str) -> MediaDetail:
        data = self._get("/api/detail", id=media_id)
        episodes = [Episode(title=(str(ep.get("name") or f"第{i}集")),
                            play_ref=str(ep.get("id") or ""))
                    for i, ep in enumerate(data.get("episodes") or [], 1)
                    if ep.get("id")]
        if not episodes:
            raise DriverError("红果详情没有可分集播放的内容")
        return MediaDetail(
            id=str(data.get("id") or media_id),
            title=str(data.get("title") or ""),
            poster=str(data.get("cover") or ""),
            type_name="/".join(str(t) for t in (data.get("tags") or [])),
            year="",
            intro=str(data.get("desc") or ""),
            score="",
            remarks=str(data.get("remarks") or ""),
            episodes=episodes,
            extra={"seasons": data.get("seasons") or []},
        )

    def resolve_stream(self, media_id: str, play_ref: str, mode: str = "") -> dict:
        det = self.detail(media_id)
        episode_id = ""
        ref = str(play_ref)
        for ep in det.episodes:
            if ep.play_ref == ref:
                episode_id = ref
                break
        if not episode_id and ref.isdigit():
            index = int(ref)
            if 1 <= index <= len(det.episodes):
                episode_id = det.episodes[index - 1].play_ref
        if not episode_id:
            raise DriverError(f"分集引用无效: {play_ref}")

        flag = "hg"
        # sid=剧 id：兼容层用它一次拉回全集时长（内核 6h 缓存），免去 ffprobe 两秒兜底。
        params = {"flag": flag, "id": episode_id, "sid": str(media_id)}
        # mode=hls：浏览器等无 HEVC 解码的客户端，让内核改走服务端转码（H.264 HLS）。
        mode = str(mode or "").strip().lower()
        if mode in ("hls", "tc"):
            params["mode"] = "hls"
        play = self._get("/api/play", **params)
        quality = play.get("quality") or {}
        options = quality.get("options") or []
        selected = next((o for o in options if str(o.get("key")) == self.quality), None)
        url = str((selected or {}).get("url") or play.get("url") or "")
        if not url:
            raise DriverError("hongguo-web 未返回播放地址")
        manifest = urllib.parse.urljoin(self.base + "/", url)
        kind = "hls" if play.get("type") == "hls" or ".m3u8" in manifest.lower() else "file"
        return {"manifest": manifest, "kind": kind, "headers": {},
                "quality": (selected or {}).get("label") or self.quality,
                "codec": (selected or {}).get("codec") or ""}
