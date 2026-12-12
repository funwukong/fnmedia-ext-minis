#!/usr/bin/env python3
"""Node 运行时探测（drpy/idj sidecar 与红果引擎共用一处）。

查找顺序：
1. 飞牛应用中心 Node 应用（/var/apps/nodejs_v*/target/bin/node，
   版本号从高到低——飞牛改应用名/升大版本时不用改代码）；
2. 一键补装落点 state/hongguo/node/bin/node；
3. /usr/local/bin/node；
4. PATH 里的 node。

结果缓存 60 秒：装/卸 Node 应用后最多一分钟反映，热路径不反复
跑 --version。找不到返回空串（调用方各自降级并提示补装）。
"""
from __future__ import annotations

import glob
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("node_runtime")

_PROXY_DIR = Path(__file__).resolve().parent
BUNDLED_NODE = _PROXY_DIR.parent / "state" / "hongguo" / "node" / "bin" / "node"
_CACHE_TTL = 60.0
_lock = threading.Lock()
_cache: tuple[float, str] = (0.0, "")


def _candidates() -> list[str]:
    out: list[tuple[int, str]] = []
    for path in glob.glob("/var/apps/nodejs_v*/target/bin/node"):
        m = re.search(r"nodejs_v(\d+)", path)
        out.append((int(m.group(1)) if m else 0, path))
    # v24 是真机验证过的版本排最前，其余按版本从高到低；
    # 每个候选还要实跑 --version 验证（应用中心可能装了个坏的/
    # 残缺的高版本，只看文件存在会选中它然后引擎起不来）。
    out.sort(key=lambda kv: (kv[0] != 24, -kv[0]))
    cands = [p for _, p in out]
    cands.append(str(BUNDLED_NODE))
    cands.append("/usr/local/bin/node")
    which = shutil.which("node")
    if which:
        cands.append(which)
    return cands


def find_node(force: bool = False) -> str:
    """返回可执行的 node 路径；找不到返回空串。"""
    global _cache
    now = time.monotonic()
    with _lock:
        if not force and now - _cache[0] < _CACHE_TTL:
            return _cache[1]
    found = ""
    for cand in _candidates():
        if not (cand and os.path.isfile(cand) and os.access(cand, os.X_OK)):
            continue
        if node_version(cand):
            found = cand
            break
        _log.warning("node candidate unusable (skip): %s", cand)
    with _lock:
        _cache = (now, found)
    return found


def node_version(path: str = "") -> str:
    """node --version 输出（如 v24.11.0）；失败返回空串。"""
    node = path or find_node()
    if not node:
        return ""
    try:
        r = subprocess.run([node, "--version"], capture_output=True,
                           text=True, timeout=8)
        return (r.stdout or "").strip()
    except (OSError, subprocess.TimeoutExpired):
        _log.debug("node --version failed", exc_info=True)
        return ""


def invalidate() -> None:
    global _cache
    with _lock:
        _cache = (0.0, "")
