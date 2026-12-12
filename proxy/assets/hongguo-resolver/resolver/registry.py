#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""独立红果 resolver 注册表：不导入 dx150，避免强制 cryptography 依赖。"""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path

from .base import DriverError
from .drivers.hongguo_web import HongguoWebDriver

_REGISTRY = {HongguoWebDriver.protocol: HongguoWebDriver}
_SITES_DIR = Path(os.environ.get(
    "MEDIA_RESOLVER_SITES",
    str(Path(__file__).resolve().parent.parent / "sites")))
_lock = threading.Lock()
_site_cache = {}
_conf_cache = None


def load_site_configs():
    global _conf_cache
    if _conf_cache is not None:
        return _conf_cache
    confs = {}
    if _SITES_DIR.is_dir():
        for fp in sorted(_SITES_DIR.glob("*.json")):
            try:
                conf = json.loads(fp.read_text(encoding="utf-8"))
                sid = str(conf.get("id") or fp.stem)
                conf["_file"] = fp.name
                confs[sid] = conf
            except Exception:
                continue
    _conf_cache = confs
    return _conf_cache


def list_sites():
    out = []
    for sid, conf in load_site_configs().items():
        out.append({"id": sid, "name": conf.get("name", sid),
                    "driver": conf.get("driver"),
                    "enabled": conf.get("enabled", True)})
    return [s for s in out if s["enabled"]]


def get_driver(site_id: str):
    with _lock:
        cached = _site_cache.get(site_id)
        if cached:
            return cached
        conf = load_site_configs().get(site_id)
        if not conf:
            raise DriverError(f"未知站点: {site_id}")
        if not conf.get("enabled", True):
            raise DriverError(f"站点已禁用: {site_id}")
        cls = _REGISTRY.get(conf.get("driver"))
        if not cls:
            raise DriverError(f"未知 driver 协议: {conf.get('driver')}")
        inst = cls(site_id, conf)
        _site_cache[site_id] = inst
        return inst
