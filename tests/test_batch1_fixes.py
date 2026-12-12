"""第一批优化（2026-12-12 全面分析报告）的回归测试。

覆盖：状态文件备份恢复、采样 warning、缓存 auto 档、PanSou 未配置
不挂线、管理页重复 id 拦截。只测纯逻辑，不碰真实 state/网络。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import config as config_mod
import fnlog
import netutil
import pansou


def test_state_json_backup_recovery(tmp_path):
    p = tmp_path / "marks.json"
    netutil.write_state_json(p, json.dumps({"v": 1}))
    netutil.write_state_json(p, json.dumps({"v": 2}))
    assert netutil.read_state_json(p) == {"v": 2}
    # 主文件损坏 → 回退 .bak1（上一版）
    p.write_text("{not json", encoding="utf-8")
    assert netutil.read_state_json(p) == {"v": 1}
    # 损坏的主文件不会被轮转进备份位污染好备份
    netutil.write_state_json(p, json.dumps({"v": 3}))
    p.write_text("{bad again", encoding="utf-8")
    assert netutil.read_state_json(p) == {"v": 1}


def test_state_json_all_corrupt_returns_empty(tmp_path):
    p = tmp_path / "history.json"
    p.write_text("{bad", encoding="utf-8")
    assert netutil.read_state_json(p) == {}
    assert netutil.read_state_json(tmp_path / "missing.json") == {}


def test_warn_sampled_first_and_suppressed(caplog):
    fnlog._WARN_SAMPLED.clear()
    log = fnlog.get_logger("test-batch1")
    with caplog.at_level("WARNING", logger="fnmedia.test-batch1"):
        fnlog.warn_sampled(log, "k1", "降级 %s", "a")
        fnlog.warn_sampled(log, "k1", "降级 %s", "b")
        fnlog.warn_sampled(log, "k2", "降级 %s", "c")
    msgs = [r.getMessage() for r in caplog.records]
    assert msgs == ["降级 a", "降级 c"]


def test_cache_budget_auto_profile(monkeypatch):
    monkeypatch.setattr(config_mod, "_TOTAL_RAM_MB", 1024)
    monkeypatch.setattr(
        config_mod.config, "read",
        lambda key, default=None: "auto" if key == "cache_budget_profile"
        else default)
    assert config_mod.cache_budget_mb("agg_cache_mb") == \
        config_mod.CACHE_BUDGET_PROFILES["low"]["agg_cache_mb"]
    monkeypatch.setattr(config_mod, "_TOTAL_RAM_MB", 8192)
    assert config_mod.cache_budget_mb("agg_cache_mb") == \
        config_mod.CACHE_BUDGET_PROFILES["standard"]["agg_cache_mb"]


def test_pansou_unconfigured_not_available(monkeypatch):
    monkeypatch.setattr(pansou, "_pansou_cfg",
                        lambda key, default: default)
    monkeypatch.setattr(pansou, "_pan_module", lambda key: object())
    # 默认地址留空 → 不提供网盘搜索线
    assert pansou._pansou_available() is False
    monkeypatch.setattr(
        pansou, "_pansou_cfg",
        lambda key, default: "https://pansou.example.test"
        if key == "pansou_url" else default)
    assert pansou._pansou_available() is True
    # 开关关 → 不提供
    monkeypatch.setattr(
        pansou, "_pansou_cfg",
        lambda key, default: False if key == "pansou_enabled"
        else "https://pansou.example.test")
    assert pansou._pansou_available() is False


def test_admin_html_no_duplicate_ids():
    import re
    html = (Path(__file__).resolve().parents[1]
            / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")
    ids = re.findall(r'\bid="([^"]+)"', html)
    dupes = sorted({i for i in ids if ids.count(i) > 1})
    assert dupes == [], f"重复 id: {dupes}"
    assert "</style>\n</style>" not in html
