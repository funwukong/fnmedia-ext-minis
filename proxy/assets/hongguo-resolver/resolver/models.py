#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""统一数据模型 —— 所有 driver 都输出这套中性结构，与具体站点协议解耦。"""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any


@dataclass
class Category:
    id: str
    name: str


@dataclass
class MediaCard:
    """列表/搜索卡片（中性）。"""
    id: str
    title: str
    poster: str = ""          # 原始海报 URL（driver 内部地址，server 层负责包装解密）
    remarks: str = ""
    score: str = ""
    type_name: str = ""
    intro: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class Episode:
    title: str                # 选集名，如「第1集」
    play_ref: str             # driver 自定义播放引用（server 解析；通常是 "ep号" 或直链）


@dataclass
class MediaDetail:
    id: str
    title: str
    poster: str = ""
    type_name: str = ""
    year: str = ""
    intro: str = ""
    score: str = ""
    actor: str = ""
    remarks: str = ""
    episodes: list[Episode] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class Page:
    items: list[MediaCard]
    page: int = 1
    pagecount: int = 1
    total: int = 0
    limit: int = 0

    def to_dict(self) -> dict:
        return {
            "list": [c.to_dict() for c in self.items],
            "page": self.page, "pagecount": self.pagecount,
            "total": self.total, "limit": self.limit,
        }
