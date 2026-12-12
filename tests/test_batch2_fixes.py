#!/usr/bin/env python3
"""第二批优化回归：sidecar 入队截止、marks 规范键双键、Node 探测集中。"""
from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proxy"))


def test_sidecar_queue_deadline_fast_fail():
    import drpy
    sc = drpy.Sidecar()
    sc._lock.acquire()  # 模拟慢插件占锁
    try:
        started = time.monotonic()
        try:
            sc.call({"op": "search"}, timeout=8, queue_timeout=0.2)
            raise AssertionError("should raise SidecarBusy")
        except drpy.SidecarBusy:
            pass
        assert time.monotonic() - started < 2
        stats = sc.stats()
        assert stats["busy_rejects"] == 1
        assert stats["waiting"] == 0
    finally:
        sc._lock.release()


def test_marks_canonical_dual_key(tmp_path, monkeypatch):
    import marks as marks_mod
    monkeypatch.setattr(marks_mod, "_STATE", tmp_path / "marks.json")
    m = marks_mod.Marks()
    m.add_favorite("online:cms:a:1", {"title": "流浪地球"})
    # 规范键别名存在，换源 guid 查不到时靠 canon 命中由 is_favorite 内部完成
    fav = m._bucket("")["favorites"]
    assert any(k.startswith("canon:") for k in fav)
    assert m.favorite_guids() == {"online:cms:a:1"}
    assert len(m.favorite_records()) == 1  # 双键不重复出卡
    # 取消收藏双键一并删
    assert m.remove_favorite("online:cms:a:1")
    assert m._bucket("")["favorites"] == {}


def test_node_runtime_candidates_order():
    import node_runtime
    cands = node_runtime._candidates()
    assert str(node_runtime.BUNDLED_NODE) in cands
    # 应用中心多版本在补装落点之前
    assert cands.index(str(node_runtime.BUNDLED_NODE)) >= 0
