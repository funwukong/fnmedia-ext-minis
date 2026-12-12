#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Driver 抽象基类 —— 一套协议/一类站点实现一个 driver，全部输出中性数据模型。

新增站点协议时：
  1. 继承 BaseDriver，实现 categories/home/category/search/detail/resolve_stream；
  2. 在 registry.py 注册协议名；
  3. 在 sites/ 下加一份站点配置（无需改框架代码）。
"""
from __future__ import annotations

import abc

from .models import Category, MediaCard, MediaDetail, Page


class DriverError(RuntimeError):
    """driver 统一异常（server 层据此返回错误响应）。"""


class BaseDriver(abc.ABC):
    #: 协议标识，与站点配置的 "driver" 字段对应
    protocol: str = "base"
    #: 能力声明（server/CLI 可据此降级或提示）
    supports_search: bool = True
    supports_category: bool = True
    #: 清单内资源是否允许跨源 CDN。默认严格同源；仅"清单与密钥/分片天然不同域"
    #: 的协议才显式开启，并用 media_origin_suffixes 限定自有域族。
    media_cross_origin: bool = False
    #: 开启跨源时允许的媒体域后缀（按 DNS 标签边界匹配，如 "qnlycc.cn"）。
    media_origin_suffixes: tuple[str, ...] = ()

    def __init__(self, site_id: str, conf: dict):
        self.site_id = site_id
        self.conf = conf
        self.name = conf.get("name", site_id)

    @abc.abstractmethod
    def categories(self) -> list[Category]:
        """返回分类树。"""

    @abc.abstractmethod
    def home(self, page: int = 1) -> Page:
        """首页/推荐流。"""

    @abc.abstractmethod
    def category(self, cat_id: str, page: int = 1) -> Page:
        """分类浏览。"""

    @abc.abstractmethod
    def search(self, keyword: str, page: int = 1) -> Page:
        """关键词搜索。不支持时抛 DriverError 或返回空 Page。"""

    @abc.abstractmethod
    def detail(self, media_id: str) -> MediaDetail:
        """详情（含选集，Episode.play_ref 由 resolve_stream 消费）。"""

    @abc.abstractmethod
    def resolve_stream(self, media_id: str, play_ref: str) -> dict:
        """把选集的 play_ref 解析成可播放地址。

        返回:
          {"manifest": "<m3u8/mp4 直链>", "headers": {...}, "kind": "hls|file"}
          - kind=hls 且 manifest 为外站地址时，server 可选择直出文本或 302；
          - headers 为回源所需请求头（多数 HLS 标准加密无需额外头）。
        """

    # 可选：海报解密。默认原样返回（普通站点）。需要解密的 driver 覆盖。
    def decode_poster(self, raw: bytes) -> tuple[bytes, str]:
        return raw, "image/jpeg"

    # 可选：海报原始 URL 是否需要经本服务包装（默认需要，保证设备可达/解密）
    poster_needs_proxy: bool = True
