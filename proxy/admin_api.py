#!/usr/bin/env python3
"""管理 API（/v/api/ext/* 管理端点）。

P2 拆分：从 proxy/app.py 抽出（行为零变化）。本模块不得反向依赖 app.py
的运行时单例；与 app.py 共享的名字在各函数内经 ``from app import ...``
延迟导入（避免循环导入，同时保留测试对 appmod.<name> 的 patch 点）。
"""
from __future__ import annotations

from fastapi.responses import HTMLResponse
from fastapi.responses import JSONResponse
from fastapi.responses import RedirectResponse
from fastapi import Depends
from fastapi import Request
from fastapi import Response
from fastapi.responses import StreamingResponse
from t4_browser import LIB_GUID as T4_LIB_GUID
from t4_browser import LIB_TITLE as T4_LIB_TITLE
import admin_auth as admin_authmod
import asyncio
import base64
import gzip
import hashlib
import os
from catalog import catalog
import catalog as catalogmod
import config as cfgmod
import chartbind
import charts as chartmod
import domain_heal as domain_heal_mod
import features
import fnusers as fnusersmod
from follow import follow_list
import hgdj as hgdjmod
import hongguo_engine
from hot import hot_cache
import httpx
import inject as inj
import json
import linepredict
import live as livemod
from store import make_guid
from store import media_guid
import metadata as metadata_mod
import netutil
import os
import providers
import re
import resume_diag as resume_diagmod
import sourcehealth
import threading
import time
import updater
import urllib.parse
import vlibs as vlibsmod

from fnlog import get_logger

_log = get_logger("app")  # 与 app._log 同一 logger 对象

from fastapi import APIRouter


def _admin_token_from_request(request: Request) -> str:
    """从请求里取管理令牌：Authorization: Bearer <token> 优先，
    其次 x-fnmedia-admin-token 头；永不从 query 取（会进访问日志）。"""
    auth = request.headers.get("authorization", "")
    if auth:
        parts = auth.split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
    return (request.headers.get("x-fnmedia-admin-token", "") or "").strip()


async def _require_admin(request: Request):
    """校验管理令牌：失败返回 401 JSON，锁定中返回 429；成功记一次成功。
    依赖返回 Response 时 FastAPI 直接用它作响应，不再执行端点函数。"""
    from app import config  # noqa: E402 延迟导入：避免与 app.py 循环导入
    candidate = _admin_token_from_request(request)
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        return JSONResponse(
            {"code": 429, "msg": "登录尝试过多，请稍后再试",
             "data": {"retry_after_seconds": int(remaining) + 1}},
            status_code=429)
    ok, reason = config.verify_admin_token(candidate)
    if ok:
        limiter.record_success(ip, candidate)
        return None
    limiter.record_failure(ip, candidate)
    msg = {"empty": "需要管理令牌登录",
           "expired": "令牌已过期，请重新生成",
           "no_token_configured": "未配置管理令牌"}.get(reason, "令牌不正确")
    return JSONResponse({"code": 401, "msg": msg,
                         "data": {"ok": False, "reason": reason}},
                        status_code=401)


async def _require_admin_write(request: Request):
    """P0-2 写接口鉴权门（2026-12-05 owner 重新决定上锁，取代 2026-11-09
    “不加鉴权”的决定）。GET/HEAD/OPTIONS 只读放行；登录接口放行；
    其余方法须带有效管理令牌。"""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    if request.url.path == "/v/api/ext/admin/login":
        return None
    if request.url.path == "/v/api/ext/admin/token/setup":
        # 首次登录取令牌：仅在从未成功验令时可用，端点内自行校验
        # admin_setup_done；成功验令后该入口永久关闭。
        return None
    return await _require_admin(request)


admin_router = APIRouter(dependencies=[Depends(_require_admin_write)])
@admin_router.get("/v/api/ext/whoami")
async def ext_whoami(request: Request):
    """回显当前请求被判定为哪种客户端，供在出问题的设备上打开管理台自检。"""
    from app import _client_of, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cl = _client_of(request)
    return {"code": 0, "msg": "", "data": {
        "kind": cl.kind, "label": cl.label, "is_tv": cl.is_tv,
        "is_mobile": cl.is_mobile, "is_web": cl.is_web,
        "strict_card": cl.strict_card,
        "ua": request.headers.get("user-agent", "")}}


@admin_router.get("/v/api/ext/live")
async def ext_live(request: Request):
    """实时播放诊断：各端最近请求、当前播放会话、转发来源与错误。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": livemod.snapshot()}


@admin_router.post("/v/api/ext/live/clear")
async def ext_live_clear(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    livemod.reset()
    return {"code": 0, "msg": "", "data": True}


# ---------------- 缓存管理（移植上游 v0.2.54） ----------------
@admin_router.get("/v/api/ext/titles-cache")
async def ext_titles_cache(request: Request):
    """在线资源缓存 titles.json 的条数/字节（管理页性能卡，issue #42）。
    文件超过配置字节上限时，顺手调度一次后台裁剪落盘（重启后打开管理页即自动瘦身）。"""
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        p = store._state
        size = p.stat().st_size if p.exists() else 0
    except Exception:
        _log.debug("ext_titles_cache failed", exc_info=True)
        size = 0
    with store._lock:
        entries = len(store._titles)
        dirty = bool(store._dirty)
    try:
        import store as _storemod
        _, max_bytes, _ = _storemod._cache_cfg()
        if max_bytes > 0 and size > max_bytes and not dirty:
            with store._lock:
                store._dirty = True
            store._schedule_flush()
    except Exception:
        _log.debug("ext_titles_cache failed", exc_info=True)
        pass
    return {"code": 0, "entries": entries, "bytes": size, "dirty": dirty}


@admin_router.post("/v/api/ext/titles-cache/clear")
async def ext_titles_cache_clear(request: Request):
    """清空在线资源缓存并重启服务（慢盘用户搜索退化时一键回到冷态，issue #42）。"""
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        store.close()
        with store._lock:
            store._titles, store._orig = {}, {}
            store._ep_index, store._media_index = {}, {}
            store._dirty = False
            store._titles_version += 1  # 标题池清空：关联缓存失效
        try:
            store._state.unlink(missing_ok=True)
        except Exception:
            _log.debug("ext_titles_cache_clear failed", exc_info=True)
            pass
    except Exception as exc:
        _log.debug("ext_titles_cache_clear failed", exc_info=True)
        return {"code": 5000, "msg": f"清空失败：{exc}"}

    def _restart():
        import os
        time.sleep(1.2)
        os.system("systemctl restart fnmedia-ext >/dev/null 2>&1 &")

    threading.Thread(target=_restart, daemon=True).start()
    return {"code": 0, "msg": "已清空，服务重启中"}


def _cache_sizes() -> dict:
    """各类可清缓存的体积/条数（管理页缓存管理卡）。"""
    from app import _AGG_BYTES_TOTAL, _agg_cache_clear, _search_cache, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = {}
    try:
        p = store._state
        out["titles"] = {"bytes": p.stat().st_size if p.exists() else 0,
                         "entries": len(store._titles), "label": "在线资源缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["titles"] = {"bytes": 0, "entries": 0, "label": "在线资源缓存"}
    try:
        cp = chartmod.STATE
        out["charts"] = {"bytes": cp.stat().st_size if cp.exists() else 0,
                         "label": "热门榜单缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["charts"] = {"bytes": 0, "label": "热门榜单缓存"}
    with catalog._lock:
        out["catalog"] = {"routes": len(catalog._routes),
                          "pages": len(catalog._page_cache),
                          "label": "海量库分类/分页缓存"}
    try:
        out["search"] = {"entries": len(_search_cache), "bytes": _AGG_BYTES_TOTAL,
                         "label": "搜索结果内存缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["search"] = {"entries": 0, "bytes": 0, "label": "搜索结果内存缓存"}
    try:
        import pansou as _pansou
        out["pansou"] = {"search_entries": len(_pansou._PANSOU_SEARCH_CACHE),
                          "states": len(_pansou._PANSOU_STATE),
                          "snapshots": len(_pansou._PANSOU_MAN_SNAP),
                          "label": "PanSou运行缓存"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["pansou"] = {"search_entries": 0, "states": 0,
                          "snapshots": 0, "label": "PanSou运行缓存"}
    try:
        out["health"] = {"entries": len(sourcehealth.snapshot())
                         if hasattr(sourcehealth, "snapshot") else 0,
                         "label": "源健康画像"}
    except Exception:
        _log.debug("_cache_sizes failed", exc_info=True)
        out["health"] = {"entries": 0, "label": "源健康画像"}
    return out


@admin_router.get("/v/api/ext/cache")
async def ext_cache_status(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "data": _cache_sizes()}


def _memory_cache_status() -> dict:
    """四类内存缓存的实时占用/预算（管理页「内存缓存」卡）。"""
    out = {"profile": str(cfgmod.config.read("cache_budget_profile", "standard")
                          or "standard"),
           "budgets_mb": {}, "usage": {}}
    for k in cfgmod.CACHE_BUDGET_KEYS:
        out["budgets_mb"][k] = cfgmod.cache_budget_mb(k)
    try:
        import hls_race as _hls  # noqa: E402 延迟导入：避免循环导入
        import app as _app       # noqa: E402,F401
        out["usage"]["agg_cache_mb"] = round(
            _app._AGG_BYTES_TOTAL / (1024 * 1024), 2)
        out["usage"]["playlist_cache_mb"] = round(
            _hls._PLAYLIST_BYTES / (1024 * 1024), 2)
        out["usage"]["hls_reg_cache_mb"] = round(
            _hls._HLS_REG_BYTES / (1024 * 1024), 2)
        out["usage"]["poster_cache_mb"] = round(
            _app._POSTER_OK_BYTES / (1024 * 1024), 2)
    except Exception:
        _log.debug("_memory_cache_status failed", exc_info=True)
    # 进程 RSS（Linux）：给用户一个"整机现在吃了多少"的参照
    try:
        with open("/proc/self/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    out["rss_mb"] = round(int(line.split()[1]) / 1024, 1)
                    break
    except Exception:
        _log.debug("_memory_cache_status rss failed", exc_info=True)
    return out


@admin_router.get("/v/api/ext/cache/memory")
async def ext_cache_memory(request: Request):
    return {"code": 0, "msg": "", "data": _memory_cache_status()}


@admin_router.post("/v/api/ext/cache/clear")
async def ext_cache_clear(request: Request):
    """一键清除指定缓存。targets: search/charts/catalog/titles/health 的子集；
    省略或 ["all"] 清前四项（health 默认保留，避免冷启动选源退化）。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, chart_cache, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    targets = body.get("targets")
    if not targets or targets == ["all"]:
        targets = ["search", "charts", "catalog", "titles"]
    targets = {str(t) for t in targets}
    done, need_restart = [], False
    if "search" in targets:
        _agg_cache_clear(); done.append("search")
    if "charts" in targets:
        try:
            chart_cache.reset(); done.append("charts")
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "catalog" in targets:
        try:
            catalog.reset(); done.append("catalog")
            _schedule_routes_refresh()
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "health" in targets:
        try:
            sourcehealth.reset(); done.append("health")
        except Exception:
            _log.debug("ext_cache_clear failed", exc_info=True)
            pass
    if "titles" in targets:
        need_restart = True
        done.append("titles")

        def _clear_titles_restart():
            from app import store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
            import os
            try:
                store.close()
                with store._lock:
                    store._titles, store._orig = {}, {}
                    store._ep_index, store._media_index = {}, {}
                    store._dirty = False
                    store._titles_version += 1  # 标题池清空：关联缓存失效
                store._state.unlink(missing_ok=True)
            except Exception:
                _log.debug("_clear_titles_restart failed", exc_info=True)
                pass
            time.sleep(1.0)
            os.system("systemctl restart fnmedia-ext >/dev/null 2>&1 &")

        threading.Thread(target=_clear_titles_restart, daemon=True).start()
    return {"code": 0, "data": {"cleared": done, "restart": need_restart},
            "msg": "已清除：" + "、".join(done) + ("，服务重启中" if need_restart else "")}


# --------------------------------------------------------------- 管理令牌：状态 / 登录 / 轮换
# 2026-12-05 owner 重新决定：给 /v/api/ext/* 写接口加鉴权门（P0-2），
# 取代 2026-11-09“不对写接口加鉴权”的决定。令牌首次生成时记入服务日志
# （仅显示一次）与 state/config.json 的 admin_token 字段，管理页登录后
# 可在“令牌轮换”里更换。不要再以“历史决定不加”为由拆掉这道门。
_ADMIN_LOGIN_LIMITER = admin_authmod.LoginAttemptLimiter()


def _admin_client_key(request: Request) -> str:
    """限流键用客户端 IP：X-Forwarded-For 首跳（飞牛前置代理场景），
    否则取直连对端地址；拿不到时用 "unknown"（仍有令牌指纹键兜底）。"""
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip() or "unknown"
    try:
        if request.client and request.client.host:
            return request.client.host
    except Exception:
        _log.debug("_admin_client_key failed", exc_info=True)
        pass
    return "unknown"


def _admin_limiter_from_config():
    """按当前配置刷新限流阈值（计数不清零）。"""
    from app import _ADMIN_LOGIN_LIMITER, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    cfg = config.get()
    _ADMIN_LOGIN_LIMITER.configure(
        cfg.get("admin_auth_max_failures") or admin_authmod.DEFAULT_MAX_FAILURES,
        cfg.get("admin_auth_lockout_seconds") if cfg.get("admin_auth_lockout_seconds") is not None else admin_authmod.DEFAULT_LOCKOUT_SECONDS,
        cfg.get("admin_auth_window_seconds") or admin_authmod.DEFAULT_WINDOW_SECONDS)
    return _ADMIN_LOGIN_LIMITER


@admin_router.get("/v/api/ext/admin/token")
async def ext_admin_token_status(request: Request):
    """管理令牌状态：掩码、长度、年龄、过期策略、宽限剩余、限流阈值。
    永不返回令牌原文（原文只在轮换成功那一次返回）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": config.admin_token_info()}


@admin_router.post("/v/api/ext/admin/login")
async def ext_admin_login(request: Request):
    """管理令牌登录校验（检查点，供后续鉴权门与管理页“验证令牌”用）。
    失败记入限流（按 IP 与令牌指纹分别计数）；锁定中返回 429。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_admin_login failed", exc_info=True)
        body = {}
    candidate = str((body or {}).get("token") or "")
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        return JSONResponse(
            {"code": 429, "msg": "登录尝试过多，请稍后再试",
             "data": {"retry_after_seconds": int(remaining) + 1}},
            status_code=429)
    ok, reason = config.verify_admin_token(candidate)
    if ok:
        limiter.record_success(ip, candidate)
        return {"code": 0, "msg": "ok",
                "data": {"ok": True, "via": reason,
                         "token": config.admin_token_info()}}
    limiter.record_failure(ip, candidate)
    locked, remaining = limiter.is_locked(ip, candidate)
    msg = {"empty": "令牌为空", "expired": "令牌已过期，请重新生成",
           "no_token_configured": "未配置管理令牌"}.get(reason, "令牌不正确")
    if locked:
        msg += f"，已锁定，请 {int(remaining) + 1} 秒后再试"
    return JSONResponse({"code": 401, "msg": msg,
                         "data": {"ok": False, "reason": reason,
                                  "retry_after_seconds": int(remaining) + 1 if locked else 0}},
                        status_code=401)


@admin_router.post("/v/api/ext/admin/token/rotate")
async def ext_admin_token_rotate(request: Request):
    """轮换管理令牌：旧令牌在宽限期（默认 24 小时）内仍可登录。
    须 body {"token": <当前令牌>, "confirm": true}：P0-4，轮换前必须
    校验当前令牌，否则任何可达者凭 confirm=true 就能夺权并把主人
    踢出管理页。新令牌原文只在本次响应里返回一次，请立即复制保存；
    刷新页面后不再显示原文（只显示掩码）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_admin_token_rotate failed", exc_info=True)
        body = {}
    if not isinstance(body, dict) or body.get("confirm") is not True:
        return JSONResponse({"code": 400, "msg": "轮换须显式确认（confirm=true）"},
                            status_code=400)
    # P0-4：先验当前令牌（失败记入限流，锁定中返回 429），再轮换。
    candidate = str((body or {}).get("token") or "")
    ip = _admin_client_key(request)
    limiter = _admin_limiter_from_config()
    locked, remaining = limiter.is_locked(ip, candidate)
    if locked:
        return JSONResponse(
            {"code": 429, "msg": "登录尝试过多，请稍后再试",
             "data": {"retry_after_seconds": int(remaining) + 1}},
            status_code=429)
    ok, reason = config.verify_admin_token(candidate)
    if not ok:
        limiter.record_failure(ip, candidate)
        msg = {"empty": "轮换须提供当前令牌",
               "expired": "当前令牌已过期，请重新生成",
               "no_token_configured": "未配置管理令牌"}.get(reason, "当前令牌不正确")
        return JSONResponse({"code": 401, "msg": msg,
                             "data": {"ok": False, "reason": reason}},
                            status_code=401)
    limiter.record_success(ip, candidate)
    new_token, info = config.rotate_admin_token()
    return {"code": 0, "msg": "已重新生成，旧令牌在宽限期内仍可用",
            "data": {"new_token": new_token, "token": info}}


@admin_router.post("/v/api/ext/admin/token/reveal")
async def ext_admin_token_reveal(request: Request):
    """显示当前令牌原文（仅已登录者可用）：调用方须已带有效令牌
    （路由级写接口门校验），返回的原文与调用方所持令牌相同，不扩大
    信任边界。用于把令牌复制到另一台设备或存入密码管理器。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    token = str(config.read("admin_token", "") or "")
    if not token:
        return JSONResponse({"code": 404, "msg": "未配置管理令牌"},
                            status_code=404)
    return {"code": 0, "msg": "", "data": {"token": token}}


@admin_router.post("/v/api/ext/admin/token/setup")
async def ext_admin_token_setup(request: Request):
    """首次登录取令牌（登录卡“生成令牌”）：仅在从未成功验令时可用，
    返回当前令牌原文供复制。首次成功验令后永久关闭（见
    config.admin_setup_done）。注意：关闭前的窗口期内，局域网内任何
    能打开管理页的设备都能取到令牌——装完请立即登录一次以关闭该入口，
    之后取令牌一律走登录后的“显示 / 复制当前令牌”。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if config.read("admin_setup_done", False):
        return JSONResponse({"code": 403, "msg": "首次登录已完成，请用已有令牌登录"},
                            status_code=403)
    token = str(config.read("admin_token", "") or "")
    if not token:
        return JSONResponse({"code": 404, "msg": "未配置管理令牌"},
                            status_code=404)
    return {"code": 0, "msg": "", "data": {"token": token}}


@admin_router.get("/v/api/ext/config/export")
async def ext_config_export(request: Request):
    from app import config  # noqa: E402
    from config_export import export_config
    return {"code": 0, "msg": "", "data": export_config(config)}


# ------------------------------------------------------- 扩展状态与诊断管理 API


@admin_router.get("/v/api/ext/cache/auto-clear")
async def ext_cache_auto_clear_status():
    """自动定时清理状态：开关/间隔/上次与下次运行时间（供管理页显示）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    enabled = bool(config.read("auto_cache_clear_enabled", True))
    interval = max(1, min(72, int(config.read("auto_cache_clear_hours", 6))))
    last = getattr(app.state, "auto_cache_last_run", None)
    next_at = getattr(app.state, "auto_cache_next_run", None)
    return {"code": 0, "data": {
        "enabled": enabled, "interval_hours": interval,
        "last_run_at": last, "next_run_at": next_at}}


# 质量标签判级的最低样本数：低于此值一律「未知」（样本不足不足以判断质量）。
MIN_QUALITY_SAMPLES = 2


@admin_router.get("/v/api/ext/source-quality")
async def ext_source_quality():
    """源质量标签：把实测画像（健康档/延迟/成功率）映射成用户可读标签与分数。

    纯内存读取，零网络。分数 0~100：健康档 50 分起，延迟与成功率线性加减。
    """
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    overrides = config.read("source_priority") or {}
    snap = sourcehealth.snapshot()
    out = []
    for src in config.all_sources():
        sid = str(src.get("id") or "")
        st = snap.get(sid) or {}
        grade = st.get("grade")
        n = st.get("samples", 0) or 0
        rate = st.get("success_rate")
        lat = st.get("avg_latency")
        # 样本门槛：只探过 1 次的源（大量启用源只在浏览/搜索时被打过一次，
        # 一次失败就熔断，画像 n=1 却会被误标「易失效」）不足以判质量。
        # 宁可标「未知」也不误导用户去停用一个其实能用的源。
        if grade is None or n < MIN_QUALITY_SAMPLES:
            label, score, cls = "未知", None, "muted"
        else:
            score = max(0, min(100, int(
                50 + (30 if grade == 0 else 10 if grade == 1 else 0)
                + (rate or 0) * 20 - min(20, (lat or 0) * 4))))
            if grade == 3:
                label, cls = "易失效", "bad"
            elif grade == 2 or (rate is not None and rate < 0.8):
                label, cls = "偶发卡顿", "bad"
            elif (lat or 0) > 1.5:
                label, cls = "偶发卡顿", "wait"
            elif score >= 80:
                label, cls = "流畅", "ok"
            else:
                label, cls = "可用", "wait"
        pr = providers.source_priority({"id": sid}, overrides)
        out.append({"id": sid, "name": src.get("name") or sid,
                    "label": label, "score": score, "cls": cls,
                    "grade": grade, "samples": n,
                    "success_rate": rate, "avg_latency": lat,
                    "last_ok": st.get("last_ok") or 0,
                    "dead_until": st.get("dead_until") or 0,
                    "dead_count": st.get("dead_count") or 0,
                    "priority": pr,
                    "enabled": bool(src.get("enabled"))})
    return {"code": 0, "data": {"sources": out}}


def _seg_direct_hits() -> int:
    """分片 302 直连累计命中数（hls_race 进程内计数，取不到返回 0）。"""
    try:
        import hls_race as _hr
        return int(getattr(_hr, "_SEG_DIRECT_HITS", 0) or 0)
    except Exception:  # noqa: BLE001
        _log.debug("seg direct hits read failed", exc_info=True)
        return 0


def _features_snapshot() -> dict:
    """优化开关快照：验收报告里直接看得到各优化是否生效（只读、零网络）。

    汇总线预测/浏览探活/零竞速直出/分片直连/海报镜像/海报磁盘六项，
    供远程排障时确认「功能到底开没开、有没有真的命中」。
    """
    from app import config  # noqa: E402,F401 延迟导入
    import linepredict
    mirror_pairs = 0
    mirror_hits = 0
    try:
        import adfilter as _af
        mirror_pairs = len(_af._mirror_pairs())
        mirror_hits = int(getattr(_af, "MIRROR_HITS", 0) or 0)
    except Exception:
        # 镜像统计只是报告附加信息，取不到就不显示（不影响验收判定）
        _log.debug("features snapshot mirror stats failed", exc_info=True)
    return {
        "linepredict": {
            "enabled": bool(config.read("linepredict_enabled", True)),
            "browse_probe": bool(config.read("browse_probe", True)),
            "zero_race": bool(config.read("linepredict_zero_race", True)),
            "max_lines": int(config.read("linepredict_max_lines", 3) or 3),
            "remembered": linepredict.count(),
        },
        "seg_direct": {
            "enabled": bool(config.read("seg_direct_enabled", False)),
            "hosts": len(config.read("seg_direct_hosts", []) or []),
            "effective": bool(config.read("seg_direct_hosts", []) or []),
            "direct_hits": _seg_direct_hits(),
        },
        "playlist_ttl": {
            "vod": int(config.read("playlist_ttl_vod", 600) or 600),
            "live": int(config.read("playlist_ttl_live", 120) or 120),
            "is_default": (int(config.read("playlist_ttl_vod", 600) or 600) == 600
                           and int(config.read("playlist_ttl_live", 120) or 120) == 120),
        },
        "poster_mirror": {"pairs": mirror_pairs, "hits": mirror_hits},
        "poster_disk": {
            "enabled": bool(config.read("poster_disk_cache_mb", 256)),
            "max_mb": int(config.read("poster_disk_cache_mb", 256) or 0),
        },
    }


@admin_router.get("/v/api/ext/install-check")
async def ext_install_check(request: Request):
    """装机后一次性验收：构建戳、配置/缓存可读、核心路由、后台任务、源健康。

    只读、零网络：全部是进程内状态自检，用于真机安装后确认接管链路完整。
    """
    from app import (BUILD_LABEL, _background_task_snapshot, app, config,
                     store)
    route_paths = {getattr(route, "path", "") for route in app.routes}
    required_routes = (
        "/_ext/healthz", "/v/api/v1/search/list", "/v/api/v1/mediadb/list",
        "/v/api/v1/play/info", "/v/api/v1/play/play",
        "/v/api/v1/stream/list", "/v/api/ext/status", "/v/api/ext/live",
        "/v/api/ext/cache", "/v/api/ext/source-health", "/v/online-admin",
    )
    missing = [path for path in required_routes if path not in route_paths]
    checks = {
        # 构建戳单独作为“提示项”：源码直跑时没有 build_info.py（值 dev），
        # 属正常开发场景，不该让整份验收判失败；装包后这里会显示版本+提交+时间。
        "build_label": {"ok": bool(BUILD_LABEL and BUILD_LABEL != "dev"),
                        "value": BUILD_LABEL, "advisory": True},
        "extension_enabled": {"ok": True,
                              "value": config.read("extension_enabled", True)},
        "config_readable": {"ok": isinstance(config.get(), dict)},
        "store_readable": {"ok": isinstance(store._titles, dict),
                           "cached_titles": len(store._titles)},
        "sources": {"total": len(config.all_sources()),
                    "enabled": len(config.enabled_sources())},
        "required_routes": {"ok": not missing, "missing": missing},
        "background_tasks": {"running": _background_task_snapshot(
            getattr(app.state, "background_tasks", set()))},
        "source_health": {"sources": len(sourcehealth.snapshot())},
        "features": {"ok": True, "advisory": True,
                     "value": _features_snapshot()},
    }
    passed = all(check.get("ok", True) for name, check in checks.items()
                 if not check.get("advisory"))
    return {"ok": passed, "build": BUILD_LABEL,
            "auth_mode": config.read("admin_auth_mode", "off"),
            "checks": checks,
            "client_acceptance": ["首页加载", "搜索", "详情/选集", "起播",
                                  "拖动进度", "续播"]}


def _acceptance_events() -> list[dict]:
    """本次播放验收会话内的事件（未开始会话时返回空）。"""
    tag = livemod.acceptance_session()
    if not tag:
        return []
    snapshot = livemod.snapshot()
    return [event for device in snapshot.get("devices", [])
            for event in device.get("events", [])
            if event.get("acceptance_session") == tag]


@admin_router.post("/v/api/ext/install-check/acceptance/start")
async def ext_acceptance_start(request: Request):
    """开始一次播放验收：清空实时记录并打会话标记，后续事件归入本次验收。"""
    body = {}
    try:
        if request.headers.get("content-type", "").startswith("application/json"):
            body = await request.json()
    except Exception:  # noqa: BLE001
        _log.debug("ext_acceptance_start bad body", exc_info=True)
    livemod.reset()
    tag = livemod.start_acceptance_session(str((body or {}).get("tag") or ""))
    return {"code": 0, "data": {"session": tag, "steps": [
        "首页加载", "搜索", "详情/选集", "起播", "拖动进度", "续播"]}}


@admin_router.post("/v/api/ext/install-check/acceptance/clear")
async def ext_acceptance_clear(request: Request):
    """结束验收：清掉会话标记与实时记录。"""
    livemod.clear_acceptance_session()
    livemod.reset()
    return {"code": 0, "data": True}


@admin_router.get("/v/api/ext/install-check/report")
async def ext_acceptance_report(request: Request):
    """导出验收报告（JSON）：装机自检 + 源健康 + 本次会话播放事件。"""
    from app import (BUILD_LABEL, _background_task_snapshot, app, config,
                     store)
    snapshot = livemod.snapshot()
    events = _acceptance_events()
    return {"ok": True, "generated_at": time.time(), "build": BUILD_LABEL,
            "session": livemod.acceptance_session(),
            "install": {"auth_mode": config.read("admin_auth_mode", "off"),
                        "extension_enabled": config.read("extension_enabled", True),
                        "cached_titles": len(store._titles),
                        "sources_total": len(config.all_sources()),
                        "sources_enabled": len(config.enabled_sources()),
                        "background_tasks": _background_task_snapshot(
                            getattr(app.state, "background_tasks", set())),
                        "features": _features_snapshot()},
            "source_health": sourcehealth.snapshot(),
            "live": {"devices": snapshot.get("devices", []),
                     "acceptance_events": events},
            "steps": ["首页加载", "搜索", "详情/选集", "起播", "拖动进度", "续播"]}


@admin_router.get("/v/api/ext/status")
async def ext_status(request: Request):
    from app import BUILD_LABEL, _background_task_history, _background_task_snapshot, _catalog_poster_metrics, app, chart_cache, config, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from config_export import redact
    overrides = config.read("source_priority") or {}
    priorities = {s["id"]: providers.source_priority(s, overrides)
                  for s in config.all_sources()}
    # P1-A5：fail-open 显性告警——身份识别失败时虚拟库默认全部可见，
    # 静默放开。status 里直接给出 DB 健康与当前默认，管理页据此告警；
    # 一键收紧走 ext_set_config 把 acl_default_visible/acl_default_online
    # 设 False（已有开关，无需新接口）。
    try:
        import fnusers as _fnusers
        _id_health = _fnusers.identity_health()
    except Exception:
        _log.debug("ext_status identity_health failed", exc_info=True)
        _id_health = {"db_ok": False, "known_users": 0,
                      "reason": "身份模块加载失败"}
    _fail_open = bool(config.read("acl_default_visible", True)) or \
        bool(config.read("acl_default_online", True))
    return {"ok": True,
            "build": BUILD_LABEL,
            "identity": _id_health,
            "fail_open_warning": (
                "身份识别不可用，虚拟库/在线搜索按 fail-open 默认全部可见"
                if not _id_health.get("db_ok") and _fail_open else ""),
            "fail_open_defaults": {
                "acl_default_visible": bool(config.read("acl_default_visible", True)),
                "acl_default_online": bool(config.read("acl_default_online", True))},
            # P0-3：状态接口须脱敏后返回。旧实现只排除 admin_token 一个键，
            # 仍会泄露宽限期内的旧令牌 admin_token_previous 与带账号密码的
            # 代理 URL（update_proxy/subscription_proxy/source_proxy）。
            "config": redact(config.get()),
            "source_priority": priorities,
            "cached_titles": len(store._titles),
            "hot": hot_cache.status(),
            "charts": chart_cache.status(),
            "catalog": catalog.status(),
            "background_tasks": _background_task_snapshot(
                getattr(app.state, "background_tasks", set())),
            "background_task_history": _background_task_history(),
            "search_metrics": providers.search_metrics_snapshot(),
            "catalog_poster_metrics": _catalog_poster_metrics(),
            "pansou_metrics": __import__("pansou")._pansou_metrics_snapshot(),
            "tmdb": {"enabled": bool(config.read("tmdb_enabled", False)),
                     "api_key_configured": bool(os.environ.get("TMDB_API_KEY")),
                     "language": config.read("tmdb_language", "zh-CN"),
                     "timeout": config.read("tmdb_timeout", 5)},
            "sidecar": __import__("drpy").sidecar_stats(),
            "hgdj": {"enabled": hgdjmod.enabled(),
                     "embedded": hgdjmod.embedded_mode(),
                     "library_total": hgdjmod.total(),
                     "engine": hongguo_engine.status()}}


@admin_router.get("/v/api/ext/diag/resume")
async def ext_diag_resume(request: Request, guid: str = ""):
    """续播诊断（只读，内存）：最近 20 条续播事件 + 指定 guid 在各分区里的记录。

    用法：真机播 30 秒退出、重进一次，再打开本端点，把 JSON 发回排查。
    只含 guid / 分区键 / ts / duration / updated_at，不含任何 token 或凭证原文。
    lookup 按 guid 与归一化后的 guid 两个键查（文件夹/线路卡 guid 上报的
    进度落在归一化后的标题/集键上）；给定 guid 能解析出规范键时，也查
    该规范键下的记录（跨线命中的那条，不用自己拼 canon:… 键）。
    """
    from app import _normalize_history_guid, app, history  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    g = (guid or "").strip()
    keys = []
    if g:
        keys = [g]
        norm = _normalize_history_guid(g)
        if norm and norm != g:
            keys.append(norm)
    return {"code": 0, "msg": "", "data": {
        "events": resume_diagmod.events(),
        "lookup": resume_diagmod.lookup(history, keys) if g else {}}}


# --------------------------------------------------------------- P2：继续观看 / 追剧 / 源健康 / 收藏元数据
@admin_router.get("/v/api/ext/continue")
async def ext_continue(request: Request, limit: int = 20):
    """继续观看：未看完的记录，按最近观看倒序，带 progress。

    P0-3 按库过滤：先取全量（history 按账号分区，每账号上限 500 条）
    再按归属库过滤、最后截到 limit——权限收回后旧记录不再展示；
    若直接在 limit 内过滤，“前 limit 条全被隐藏时”可见的旧记录就
    永远翻不出来。无归属 brief（缓存已淘汰）的记录不再展示，与
    play/list 的口径一致。
    """
    from app import _brief_viewable, _chart_extra_keys, _viewer_ctx, app, chart_cache, history, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    for rec in history.continue_watching(limit=500):
        ig = rec.get("item_guid", "")
        brief = store.get_title_by_guid(ig)
        if brief is None:
            ep = store.get_episode(ig) or {}
            brief = store.get_title_by_guid(ep.get("online_guid", "")) or None
        if brief is None:
            continue
        extra = _chart_extra_keys(ig) if chart_cache.is_chart_guid(ig) \
            else None
        if not _brief_viewable(request, brief, extra_keys=extra, _ctx=_viewer_ctx(request)):
            continue
        out.append(rec)
    return {"code": 0, "msg": "", "data": out[:max(1, int(limit))]}


@admin_router.get("/v/api/ext/follow")
async def ext_follow_list(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    if not config.read("follow_enabled",True):
        return {"code": 0, "msg": "", "data": []}
    return {"code": 0, "msg": "", "data": follow_list.list()}


@admin_router.post("/v/api/ext/follow")
async def ext_follow_set(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    guid, title = (body.get("guid") or ""), (body.get("title") or "")
    if body.get("action") == "unfollow":
        return {"code": 0, "msg": "", "data": follow_list.unfollow(guid)}
    if not guid:
        return {"code": 1, "msg": "guid required", "data": False}
    return {"code": 0, "msg": "", "data": follow_list.follow(
        guid, title, int(body.get("episodes", 0) or 0))}


@admin_router.post("/v/api/ext/follow/check")
async def ext_follow_check(request: Request):
    """追剧提醒：body {counts: {guid: 当前总集数}}，返回有更新的条目。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    counts = body.get("counts") or {}
    return {"code": 0, "msg": "", "data": follow_list.check_updates(
        {str(k): int(v) for k, v in counts.items()})}


@admin_router.get("/v/api/ext/source-health")
async def ext_source_health(request: Request):
    """源健康快照：成功率 / 延迟 / 连续失败 / 死亡冷却，供管理页标红降级源。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": sourcehealth.snapshot()}


@admin_router.post("/v/api/ext/source-health/reset")
async def ext_source_health_reset(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    sourcehealth.reset(body.get("key") or None)
    return {"code": 0, "msg": "", "data": True}


@admin_router.post("/v/api/ext/source/heal")
async def ext_source_heal(request: Request):
    """域名自愈：对一个源依次试备用域名，返回第一个返回正常内容的 API 地址。"""
    from app import _domain_heal_enabled, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    sid = body.get("id") or ""
    src = next((s for s in config.all_sources() if s.get("id") == sid), None)
    if not src:
        return {"code": 1, "msg": "source not found", "data": None}
    if not _domain_heal_enabled():
        # 域名自愈开关关闭：不试备用域名、不换域名，直接返回空结果。
        return {"code": 0, "msg": "domain heal disabled", "data": None}
    backups = (config.read("source_domain_backups") or {}).get(sid, [])
    import httpx as _httpx

    def _fetch(url: str):
        # 先 verify=True；自签/IP/证书链不完整的自建源会报 SSL 错，
        # 此时退回 verify=False 再试一次（P1-D9：verify=False 只在
        # 安全校验失败时启用，不再无条件关闭校验）。
        # 自愈只判 200 + 正常页面，不带任何凭据。
        import ssl as _ssl
        with _httpx.Client(timeout=12, verify=True, trust_env=False) as c:
            try:
                r = c.get(url, headers={"User-Agent": "Mozilla/5.0"})
            except _httpx.ConnectError as exc:
                _ctx = getattr(exc, "__context__", None)
                _ssl_err = isinstance(_ctx, _ssl.SSLError) or \
                    "certificate" in str(exc).lower() or "ssl" in str(exc).lower()
                if not _ssl_err:
                    raise
                _log.debug("heal fetch SSL 校验失败，退回 verify=False: %s", url)
                with _httpx.Client(timeout=12, verify=False,
                                   trust_env=False) as c2:
                    r = c2.get(url, headers={"User-Agent": "Mozilla/5.0"})
            return r.status_code, r.text

    # fetch 是同步 httpx.Client（单个候选最长阻塞 12s、候选可多个）。
    # 必须放线程池跑，否则整个事件循环被卡住，期间所有请求（包括播放）停摆。
    healed = await asyncio.to_thread(
        domain_heal_mod.heal, src["api"], ext=body.get("ext", ""),
        backups=backups, fetch=_fetch)
    return {"code": 0, "msg": "", "data": healed}


@admin_router.post("/v/api/ext/favorite/enrich")
async def ext_favorite_enrich(request: Request):
    """收藏元数据补全：用同名其他源的条目补齐收藏记录的空字段，不改已有值。"""
    # P0-3：与 favorite/list 同口径——先按账号分区 + 按库过滤再补全，
    # 否则未过滤的原始记录会经此端点漏回给无权账号。
    from app import _favorite_viewable, _viewer_ctx, app, config, marks, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    recs = [r for r in marks.favorite_records()
            if _favorite_viewable(request, r, _ctx=_viewer_ctx(request))]
    if not config.read("metadata_enabled",True):
        return {"code": 0, "msg": "", "data": recs}
    # 候选：当前已缓存的全部标题 brief。
    cands = []
    try:
        cands = [dict(b) for b in store._titles.values()] if hasattr(store, "_titles") else []
    except Exception:
        _log.debug("ext_favorite_enrich failed", exc_info=True)
        cands = []
    out = []
    for r in recs:
        brief = {"title": r.get("title", ""), "year": r.get("year", ""),
                 "area": "", "score": "", "overview": "", "poster": r.get("poster", ""),
                 "actor": "", "director": ""}
        out.append({**r, **{k: v for k, v in metadata_mod.enrich_brief(brief, cands).items()
                            if k in ("year", "area", "score", "overview", "poster") and v}})
    return {"code": 0, "msg": "", "data": out}


# --------------------------------------------------------------- 版本更新
@admin_router.get("/v/api/ext/update/check")
async def ext_update_check(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    force = request.query_params.get("force") in ("1", "true", "yes")
    return await updater.check(force=force)


@admin_router.get("/v/api/ext/update/status")
async def ext_update_status(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return updater.status()


@admin_router.post("/v/api/ext/update/now")
async def ext_update_now(request: Request):
    # 仅管理台显式触发；下载校验后交给 fnOS 应用中心正规升级（会短暂重启服务）。
    # P0-2：鉴权由路由级写接口门统一负责（须带有效管理令牌），旧的
    # x-fnmedia-admin 自定义头是可伪造的静态值，不再作为凭证。
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_update_now failed", exc_info=True)
        body = {}
    if body.get("confirm") is not True:
        return JSONResponse({"code": 403,
                             "msg": "需要在管理页显式确认后才能执行更新"},
                            status_code=403)
    return await updater.start_update()


@admin_router.post("/v/api/ext/source/priority")
async def ext_source_priority(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    mapping = body.get("priority") if isinstance(body.get("priority"), dict) else body
    ok, msg = config.set_source_priority(mapping if isinstance(mapping, dict) else {})
    if "prefer_quality_source" in body:
        config.save({"prefer_quality_source": bool(body["prefer_quality_source"])})
    return {"code": 0 if ok else 400, "msg": msg,
            "data": {"source_priority": config.source_priorities()}}


def _virtual_lib_list() -> list[dict]:
    """供管理台展示的虚拟媒体库清单（全部注入库），含显隐与排序。"""
    from app import CATALOG_LIB_GUIDS, CHART_LIB_GUIDS, catalog_enabled, chart_cache, charts_enabled, config, hgdj_enabled, standalone_lib_guid, standalone_lib_name, standalone_sources_active, t4_browser  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    out.append({"guid": T4_LIB_GUID, "key": vlibsmod.K_T4, "title": T4_LIB_TITLE,
                "kind": "t4", "group": "t4", "enabled": bool(t4_browser.sources()),
                "count": len(t4_browser.sources())})
    for cat, title, _c in chartmod.CHART_CATEGORIES:
        out.append({"guid": CHART_LIB_GUIDS[cat],
                    "key": vlibsmod.make_key(vlibsmod.K_CHART, cat),
                    "title": title, "kind": "chart",
                    "group": "hot", "enabled": charts_enabled(),
                    "count": len(chart_cache.items(cat))})
    for cat, title, _c in catalogmod.visible_categories():
        is_welfare = cat in catalogmod.WELFARE_CATS
        available = catalog.available(cat)
        out.append({"guid": CATALOG_LIB_GUIDS[cat],
                    "key": vlibsmod.make_key(vlibsmod.K_CATALOG, cat),
                    "title": title, "kind": "catalog",
                    "group": "catalog",
                    "enabled": available and (catalogmod._welfare_on() if is_welfare else catalog_enabled()),
                    "count": catalog.total(cat) if available else 0,
                    # 建库中只在路由重建真正进行时显示；扫描完成后仍无路由
                    # 说明当前启用的资源站没有该类目，前端要显示“暂无可用分类”
                    # 而不是永远转圈的“建库中…”。
                    "building": bool(getattr(catalog, "_refreshing", False)),
                    "scanned": bool(getattr(catalog, "_updated", 0))})
    for s in standalone_sources_active():
        out.append({"guid": standalone_lib_guid(s["id"]),
                    "key": vlibsmod.make_key(vlibsmod.K_STANDALONE, s["id"]),
                    "title": standalone_lib_name(s), "kind": "standalone",
                    "group": "standalone",
                    "enabled": catalog.standalone_available(s["id"]), "count": 0})
    # >>> PRIVATE:CATVOD
    try:
        import xlib
        from app import _xlib_active_cats  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for cat in _xlib_active_cats():
            out.append({"guid": xlib.lib_guid(cat["id"]),
                        "key": vlibsmod.make_key(vlibsmod.K_XLIB, cat["id"]),
                        "title": cat["title"], "kind": "xlib",
                        "group": "xlib", "enabled": True, "count": 0})
    except Exception:
        _log.debug("_virtual_lib_list failed", exc_info=True)
        pass
    # <<< PRIVATE:CATVOD
    if hgdj_enabled():
        out.append({"guid": hgdjmod.lib_guid(), "key": vlibsmod.K_HGDJ,
                    "title": hgdjmod.HGDJ_LIB_NAME, "kind": "hgdj",
                    "group": "hgdj", "enabled": hgdjmod.total() > 0,
                    "count": hgdjmod.total()})
    hidden = vlibsmod.hidden_libs()
    pinned = config.pinned_lib_guids()
    order = vlibsmod.lib_order()
    for d in out:
        d["hidden"] = d["key"] in hidden
        d["pinned"] = d["guid"] in pinned
        try:
            d["order"] = order.index(d["key"])
        except ValueError:
            d["order"] = -1
    return out


@admin_router.get("/v/api/ext/libs")
async def ext_libs(request: Request):
    from app import app, catalog_enabled, charts_enabled, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return {"code": 0, "msg": "", "data": {
        "hot_enabled": charts_enabled(),
        "catalog_enabled": catalog_enabled(),
        "libs": _virtual_lib_list(),
        "placement": vlibsmod.lib_placement_default(),
        "anchor": vlibsmod.lib_anchor(),
        "order": vlibsmod.lib_order()}}


@admin_router.post("/v/api/ext/lib/pin")
async def ext_lib_pin(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    guid = str(body.get("guid") or "")
    on = bool(body.get("pinned"))
    ok, msg = config.set_lib_pinned(guid, on)
    return {"code": 0 if ok else 400, "msg": msg,
            "data": {"pinned_libs": sorted(config.pinned_lib_guids())}}


@admin_router.get("/v/api/ext/accounts")
async def ext_accounts(request: Request):
    """子账号列表（从飞牛官方数据库只读读取）+ 每个账号的允许库列表。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    accounts = fnusersmod.list_users()
    out = []
    for a in accounts:
        allowed = vlibsmod.account_allowlist(a["guid"])
        # fnusers 给的是 name，管理页按 username 读，这里补齐
        out.append({**a, "username": a.get("name") or a["guid"],
                    "allowed": allowed, "configured": allowed is not None})
    return {"code": 0, "msg": "", "data": {"accounts": out,
                                           "acl_default_visible": vlibsmod.acl_default_visible(),
                                           "acl_default_online": vlibsmod.acl_default_online()}}


@admin_router.post("/v/api/ext/account/acl")
async def ext_account_acl(request: Request):
    """设置某账号允许看到的虚拟库（allow: [库键, ...]，空列表=不允许看任何
    虚拟库；不传/传 null=取消限制，改回默认：fail-open 下默认可见）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = vlibsmod.set_account_acl(body.get("guid"), body.get("allow", None))
    return {"code": 0 if ok else 1, "msg": msg}


@admin_router.post("/v/api/ext/account/defaults")
async def ext_account_defaults(request: Request):
    """设置未配置账号的默认可见性（acl_default_visible / acl_default_online）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    cfg = config.get()
    if "acl_default_visible" in body:
        cfg["acl_default_visible"] = bool(body["acl_default_visible"])
    if "acl_default_online" in body:
        cfg["acl_default_online"] = bool(body["acl_default_online"])
    config.save(cfg)
    return {"code": 0, "msg": "ok"}


@admin_router.get("/v/api/ext/local-libs")
async def ext_local_libs(request: Request):
    """返回官方本地库的 guid/name 列表（供“after”锚点选择）。"""
    from app import _all_virtual_lib_guids, app, up_client  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    libs = []
    try:
        client = up_client(request)
        r = await client.get("http://localhost/v/api/v1/mediadb/list")
        data = r.json()
        vlib_guids = _all_virtual_lib_guids()
        for d in (data.get("data") or []):
            if d.get("guid") in vlib_guids:
                continue
            libs.append({"guid": d.get("guid"),
                         "name": d.get("name") or d.get("mdb_name")})
    except Exception:
        _log.debug("ext_local_libs failed", exc_info=True)
        pass
    return {"code": 0, "msg": "", "data": {"libs": libs}}


@admin_router.post("/v/api/ext/lib/visibility")
async def ext_lib_visibility(request: Request):
    """设置某个虚拟媒体库的全局显隐（管理员级，不分账号）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = vlibsmod.set_hidden(body.get("key"), bool(body.get("hidden", False)))
    return {"code": 0 if ok else 1, "msg": msg}


@admin_router.post("/v/api/ext/lib/order")
async def ext_lib_order(request: Request):
    """保存虚拟媒体库自定义顺序（order: [库键, ...]）和相对本地库位置
    （placement: front/back/after；after 时可带 anchor 本地库 guid）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    ok, msg = vlibsmod.set_order(body.get("order"), body.get("placement"),
                                 body.get("anchor"))
    return {"code": 0 if ok else 1, "msg": msg}


@admin_router.post("/v/api/ext/hot/refresh")
async def ext_hot_refresh(request: Request):
    from app import app, chart_cache, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    await chart_cache.refresh(force=True)
    try:
        if catalog.routes_stale():
            await asyncio.wait_for(
                catalog.refresh_routes(config.enabled_sources()), timeout=90)
    except Exception:
        _log.debug("ext_hot_refresh failed", exc_info=True)
        pass
    return {"code": 0, "msg": "", "data": chart_cache.status()}


@admin_router.post("/v/api/ext/hgdj/diagnose")
async def ext_hgdj_diagnose(request: Request):
    """红果环境全通检测：开关/Node/引擎/上游列表/剧集/取流逐项实测。"""
    checks = await hgdjmod.diagnose()
    return {"code": 0, "msg": "", "data": {"checks": checks,
                                           "engine": hongguo_engine.status()}}


@admin_router.post("/v/api/ext/hgdj/install-node")
async def ext_hgdj_install_node(request: Request):
    """一键补装 Node（下载官方 LTS 到 state，不依赖应用中心）。"""
    state = await hongguo_engine.install_node()
    return {"code": 0, "msg": "", "data": state}


@admin_router.post("/v/api/ext/hgdj/refresh")
async def ext_hgdj_refresh(request: Request):
    """强制重新建库（片单扩容后手动触发，不等 TTL）。"""
    hgdjmod.invalidate_config_cache()
    hgdjmod.kick_refresh(force=True)
    return {"code": 0, "msg": "", "data": {"library_total": hgdjmod.total()}}


@admin_router.get("/v/api/ext/online")
async def ext_online(q: str = "", limit: int = 200):
    from app import app, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    items = []
    for g, b in store._titles.items():
        items.append({
            "guid": g, "title": b.get("title"), "year": b.get("year"),
            "area": b.get("area"), "remarks": b.get("remarks"),
            "score": b.get("score"), "provider": b.get("online_id", "").split(":")[0],
            "episodes": sum(len(e) for e in b.get("lines", {}).values()),
            "poster": b.get("poster"),
        })
    items.sort(key=lambda x: x.get("year") or "", reverse=True)
    if q:
        items = [x for x in items if q.lower() in (x["title"] or "").lower()]
    return {"code": 0, "data": items[:limit]}


@admin_router.post("/v/api/ext/config/restore-preview")
async def ext_config_restore_preview(request: Request):
    from app import config  # noqa: E402
    from config_export import preview_restore
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"code": 400, "msg": "无效JSON"}, status_code=400)
    return {"code": 0, "msg": "", "data": preview_restore(config, body)}


@admin_router.post("/v/api/ext/config/restore")
async def ext_config_restore(request: Request):
    from app import (_agg_cache_clear, _AGG_CACHE, _search_cache, _schedule_routes_refresh,
                     app, chart_cache, catalog, config)  # noqa: E402
    from config_export import apply_restore
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"code": 400, "msg": "无效JSON"}, status_code=400)
    data = apply_restore(config, body.get("document") or body,
                         confirm=body.get("confirm") is True)
    if data.get("ok") and data.get("applied"):
        _agg_cache_clear()
        try:
            chart_cache.reset()
            catalog.reset()
        except Exception:
            _log.debug("config restore cache reset failed", exc_info=True)
        _schedule_routes_refresh()
        from config_health import check as check_config_health
        data["cache_reset"] = True
        data["health"] = check_config_health(config, catalog, app)
    return {"code": 0 if data.get("ok") else 400, "msg": "", "data": data}


@admin_router.post("/v/api/ext/config/reset")
async def ext_reset_config():
    """一键重置：清空所有设置与资源站列表（内置源可用「恢复内置」找回）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        ok, msg = config.reset_all()
    except Exception as exc:  # noqa: BLE001
        _log.debug("config reset failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})
    if not ok:
        return JSONResponse({"code": 500, "msg": msg})
    return JSONResponse({"code": 0, "msg": "", "data": {"reset": True}})


# 管理页回显用的配置键（只读标量，不含令牌/来源等敏感项）
_CONFIG_ECHO_KEYS = (
    "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
    "hls_reg_cache_mb", "poster_cache_mb", "poster_disk_cache_mb",
)


@admin_router.get("/v/api/ext/config")
async def ext_get_config(request: Request):
    """读管理页回显用的配置（只回只读标量键）。"""
    from app import config  # noqa: E402,F401 延迟导入：避免循环导入
    cfg = config.get() or {}
    return {"code": 0, "msg": "", "data": {
        k: cfg.get(k) for k in _CONFIG_ECHO_KEYS if k in cfg}}


@admin_router.post("/v/api/ext/config")
async def ext_set_config(request: Request):
    from app import HOT_DEFAULT_TITLE, _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, chart_cache, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    allowed = {
        "extension_enabled",
        "max_per_keyword", "filter_junk", "junk_keywords", "online_first",
        "hot_library_enabled", "hot_library_title", "hot_limit",
        "hot_per_source", "hot_pages_per_source", "hot_refresh_interval",
        "catalog_library_enabled",
        "t4_library_enabled",
        "welfare_library_enabled",
        "hgdj_enabled", "hgdj_url", "hgdj_cache_max_mb",  # 红果剧场
        "prefer_quality_source",
        "line_fastest", "line_fastest_max", "line_fastest_timeout",
        "line_fastest_prefer", "line_autofail", "fixed_line_direct",
        "linepredict_zero_race",  # 可信预测零竞速直出开关（默认开）
        "mid_playback_switch",  # 播放中静默换线开关（默认开）
        "browse_probe",  # 浏览时探活开关（默认开，关掉恢复旧行为）
        "poster_speed_badge",  # 海报速度角标开关（默认开）
        "seg_direct_enabled", "seg_direct_hosts",  # 分片 CDN 直连绕行
        "skip_intro_enabled", "skip_intro_seconds",  # 跳过片头（默认关/0）
        "skip_outro_enabled", "skip_outro_seconds",  # 跳过片尾（默认关/0）
        "main_ready_budget",  # 慢线起播预算（秒），实时读取，改后即时生效
        "folder_bind_wait",  # 二级目录冷片绑定等待预算（秒），默认 8.0，夹取 [0, 25]
        "prewarm_mode",
        "pan_cache_cleanup_enabled", "pan_cache_ttl_hours",
        "pan_cache_ttl_days",
        "pansou_enabled", "pansou_url", "pansou_cloud_types",
        "pansou_src", "pansou_timeout", "pansou_limit",
        "update_proxy",
        # 内存缓存预算（v1.2.6）：档位 + 四个 MB 键，改后实时生效
        "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
        "hls_reg_cache_mb", "poster_cache_mb", "poster_disk_cache_mb",
        "poster_mirror_hosts",  # 海报防盗链镜像对
        "source_sort_mode",  # 源排序模式 auto/user
        "playlist_ttl_vod", "playlist_ttl_live",  # 播放清单缓存 TTL（秒）
        "auto_cache_clear_enabled",  # 运行缓存自动定时清理
        "auto_cache_clear_hours",  # 自动清理间隔（小时）
        "source_user_order",  # 用户拖拽顺序（source_id 列表）
        # 高级设置（原无 UI 的开关，管理页高级设置卡）
        "follow_enabled", "source_health_enabled", "domain_heal_enabled",
        "metadata_enabled", "related_enabled",
        "tmdb_enabled", "tmdb_language", "tmdb_timeout",
    }
    # >>> PRIVATE:CATVOD
    allowed.add("pan_lib_enabled")
    # <<< PRIVATE:CATVOD
    patch = {k: v for k, v in body.items() if k in allowed}
    for _bk in ("follow_enabled", "source_health_enabled",
                "domain_heal_enabled", "metadata_enabled",
                "related_enabled", "tmdb_enabled"):
        if _bk in patch:
            patch[_bk] = bool(patch[_bk])
    if "tmdb_language" in patch:
        patch["tmdb_language"] = str(patch["tmdb_language"] or "zh-CN").strip()[:16] or "zh-CN"
    if "tmdb_timeout" in patch:
        try:
            patch["tmdb_timeout"] = max(1, min(30, int(float(patch["tmdb_timeout"]))))
        except (TypeError, ValueError):
            patch.pop("tmdb_timeout", None)
    if "extension_enabled" in patch:
        patch["extension_enabled"] = bool(patch["extension_enabled"])
    if "prewarm_mode" in patch:
        # 只允许两种预热方式，非法值回退默认 realtime（方案A）
        patch["prewarm_mode"] = "persist" if str(patch["prewarm_mode"]) == "persist" else "realtime"
    if "hot_library_title" in patch:
        patch["hot_library_title"] = str(patch["hot_library_title"]).strip()[:20] or HOT_DEFAULT_TITLE
    # 非法 hot_* 输入直接 500 的防护（P1-B13）：四处 int() 原先无 try，
    # 传 "abc" 会抛错且本次全部合法键一并失败。非法值剔除并记入
    # ignored_keys 回显，其余合法键照常保存。
    _dropped: list[str] = []
    if "hot_limit" in patch:
        try:
            patch["hot_limit"] = max(60, min(800, int(patch["hot_limit"])))
        except (TypeError, ValueError):
            _dropped.append("hot_limit")
            patch.pop("hot_limit", None)
    if "hot_per_source" in patch:
        try:
            patch["hot_per_source"] = max(20, min(240, int(patch["hot_per_source"])))
        except (TypeError, ValueError):
            _dropped.append("hot_per_source")
            patch.pop("hot_per_source", None)
    if "hot_pages_per_source" in patch:
        try:
            patch["hot_pages_per_source"] = max(1, min(10, int(patch["hot_pages_per_source"])))
        except (TypeError, ValueError):
            _dropped.append("hot_pages_per_source")
            patch.pop("hot_pages_per_source", None)
    if "hot_refresh_interval" in patch:
        try:
            patch["hot_refresh_interval"] = max(1 * 3600, min(24 * 3600,
                                                              int(patch["hot_refresh_interval"])))
        except (TypeError, ValueError):
            _dropped.append("hot_refresh_interval")
            patch.pop("hot_refresh_interval", None)
    if "main_ready_budget" in patch:
        # 实时读取 + 夹取 [0.8, 2.8]：非法值回落 2.4（见 config.clamp_main_ready_budget）
        patch["main_ready_budget"] = cfgmod.clamp_main_ready_budget(
            patch["main_ready_budget"])
    if "folder_bind_wait" in patch:
        try:
            patch["folder_bind_wait"] = max(
                0.0, min(25.0, float(patch["folder_bind_wait"])))
        except (TypeError, ValueError):
            patch.pop("folder_bind_wait", None)
    if "update_proxy" in patch:
        pu = str(patch["update_proxy"]).strip()[:300]
        patch["update_proxy"] = pu if re.match(r"^(https?|socks5h?)://", pu) else ""
    if "pan_cache_ttl_hours" in patch:
        try:
            # 允许 1 小时 ~ 30 天（与上游钳制一致）
            patch["pan_cache_ttl_hours"] = max(
                1, min(720, int(float(patch["pan_cache_ttl_hours"]))))
        except (TypeError, ValueError):
            patch.pop("pan_cache_ttl_hours", None)
    for _ttl_key, _lo, _hi, _dflt in (
            ("playlist_ttl_vod", 60, 3600, 600),
            ("playlist_ttl_live", 30, 600, 120)):
        if _ttl_key in patch:
            try:
                patch[_ttl_key] = max(_lo, min(_hi, int(float(patch[_ttl_key]))))
            except (TypeError, ValueError):
                patch[_ttl_key] = _dflt
    if "auto_cache_clear_enabled" in patch:
        patch["auto_cache_clear_enabled"] = bool(patch["auto_cache_clear_enabled"])
    if "auto_cache_clear_hours" in patch:
        try:
            patch["auto_cache_clear_hours"] = max(
                1, min(72, int(patch["auto_cache_clear_hours"])))
        except (TypeError, ValueError):
            patch.pop("auto_cache_clear_hours", None)
    if "source_sort_mode" in patch:
        mode = str(patch["source_sort_mode"] or "auto").strip().lower()
        patch["source_sort_mode"] = mode if mode in ("auto", "user") else "auto"
    if "source_user_order" in patch:
        order_raw = patch["source_user_order"]
        ids: list[str] = []
        if isinstance(order_raw, list):
            known = {str(x.get("id") or "") for x in config.all_sources()}
            for sid in order_raw[:500]:
                sid_s = str(sid or "").strip()
                if sid_s in known and sid_s not in ids:
                    ids.append(sid_s)
        patch["source_user_order"] = ids
    if "poster_mirror_hosts" in patch:
        pairs = []
        raw_pairs = patch["poster_mirror_hosts"]
        if not isinstance(raw_pairs, list):
            raw_pairs = []
        for item in raw_pairs[:50]:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                src = str(item[0] or "").strip().lower()
                cdn = str(item[1] or "").strip()
                if src and cdn and "://" not in src and "://" not in cdn:
                    pairs.append([src, cdn])
        patch["poster_mirror_hosts"] = pairs
    if "pan_cache_cleanup_enabled" in patch:
        patch["pan_cache_cleanup_enabled"] = bool(
            patch["pan_cache_cleanup_enabled"])
    if "seg_direct_enabled" in patch:
        patch["seg_direct_enabled"] = bool(patch["seg_direct_enabled"])
    if "seg_direct_hosts" in patch:
        _raw = patch["seg_direct_hosts"]
        if isinstance(_raw, str):
            _raw = _raw.replace("\n", ",").split(",")
        _hosts = []
        for _it in (_raw or []):
            _h = str(_it or "").strip().lower().lstrip(".")
            if _h and "/" not in _h and _h not in _hosts:
                _hosts.append(_h[:120])
        patch["seg_direct_hosts"] = _hosts[:64]
    if "cache_budget_profile" in patch:
        # 只允许三档；非法值回落 standard（保持旧版容量，不会突然缩水）
        _profile = str(patch["cache_budget_profile"] or "").strip().lower()
        patch["cache_budget_profile"] = (
            _profile if _profile in cfgmod.CACHE_BUDGET_PROFILES
            or _profile in ("custom", "auto") else "standard")
    for _mb_key in cfgmod.CACHE_BUDGET_KEYS:
        if _mb_key in patch:
            patch[_mb_key] = cfgmod.clamp_cache_budget_mb(
                patch[_mb_key],
                cfgmod.CACHE_BUDGET_PROFILES["standard"][_mb_key])
    if "poster_disk_cache_mb" in patch:
        try:
            # 0 = 关闭磁盘缓存；上限 4096MB
            patch["poster_disk_cache_mb"] = max(
                0, min(4096, int(float(patch["poster_disk_cache_mb"]))))
        except (TypeError, ValueError):
            patch.pop("poster_disk_cache_mb", None)
    if "pansou_enabled" in patch:
        patch["pansou_enabled"] = bool(patch["pansou_enabled"])
    if "filter_junk" in patch:
        patch["filter_junk"] = bool(patch["filter_junk"])
    if "online_first" in patch:
        patch["online_first"] = bool(patch["online_first"])
    if "hot_library_enabled" in patch:
        patch["hot_library_enabled"] = bool(patch["hot_library_enabled"])
    if "catalog_library_enabled" in patch:
        patch["catalog_library_enabled"] = bool(
            patch["catalog_library_enabled"])
    if "t4_library_enabled" in patch:
        patch["t4_library_enabled"] = bool(patch["t4_library_enabled"])
    if "welfare_library_enabled" in patch:
        patch["welfare_library_enabled"] = bool(patch["welfare_library_enabled"])
    if "hgdj_enabled" in patch:
        patch["hgdj_enabled"] = bool(patch["hgdj_enabled"])
    if "hgdj_url" in patch:
        patch["hgdj_url"] = str(patch["hgdj_url"] or "").strip()[:200]
    if "hgdj_cache_max_mb" in patch:
        try:
            patch["hgdj_cache_max_mb"] = max(
                0, min(102400, int(patch["hgdj_cache_max_mb"])))
        except (TypeError, ValueError):
            _dropped.append("hgdj_cache_max_mb")
            patch.pop("hgdj_cache_max_mb", None)
    if "extension_enabled" in patch:
        patch["extension_enabled"] = bool(patch["extension_enabled"])
    if "prefer_quality_source" in patch:
        patch["prefer_quality_source"] = bool(patch["prefer_quality_source"])
    if "line_fastest" in patch:
        patch["line_fastest"] = bool(patch["line_fastest"])
    if "line_autofail" in patch:
        patch["line_autofail"] = bool(patch["line_autofail"])
    if "fixed_line_direct" in patch:
        patch["fixed_line_direct"] = bool(patch["fixed_line_direct"])
    if "poster_speed_badge" in patch:
        patch["poster_speed_badge"] = bool(patch["poster_speed_badge"])
    if "pan_lib_enabled" in patch:
        patch["pan_lib_enabled"] = bool(patch["pan_lib_enabled"])
    if "mid_playback_switch" in patch:
        patch["mid_playback_switch"] = bool(patch["mid_playback_switch"])
    if "linepredict_zero_race" in patch:
        patch["linepredict_zero_race"] = bool(patch["linepredict_zero_race"])
    if "browse_probe" in patch:
        patch["browse_probe"] = bool(patch["browse_probe"])
    if "skip_intro_enabled" in patch:
        patch["skip_intro_enabled"] = bool(patch["skip_intro_enabled"])
    if "skip_outro_enabled" in patch:
        patch["skip_outro_enabled"] = bool(patch["skip_outro_enabled"])
    if "skip_intro_seconds" in patch:
        patch["skip_intro_seconds"] = cfgmod.clamp_skip_seconds(
            patch["skip_intro_seconds"])
    if "skip_outro_seconds" in patch:
        patch["skip_outro_seconds"] = cfgmod.clamp_skip_seconds(
            patch["skip_outro_seconds"])
    sources_changed = False
    if "sources" in body and isinstance(body["sources"], list):
        cur = {s["id"]: s for s in config.all_sources()}
        for ch in body["sources"]:
            sid = ch.get("id")
            if sid in cur:
                if isinstance(ch.get("enabled"), bool) and \
                        cur[sid].get("enabled") != ch["enabled"]:
                    cur[sid]["enabled"] = ch["enabled"]
                    sources_changed = True
                if isinstance(ch.get("standalone"), bool) and \
                        bool(cur[sid].get("standalone")) != ch["standalone"]:
                    cur[sid]["standalone"] = ch["standalone"] and cur[sid].get("kind") != "t4"
                    sources_changed = True
                if isinstance(ch.get("loose_filter"), bool):
                    cur[sid]["loose_filter"] = ch["loose_filter"]
                if isinstance(ch.get("adult"), bool):
                    cur[sid]["adult"] = ch["adult"] and bool(cur[sid].get("standalone"))
        patch["sources"] = list(cur.values())
    # 回显被忽略的键（P1-B5）：不在 allowed 集里的 body 键、非法 hot_*
    # 被剔除的键、save() 丢弃的未知键，避免“保存成功但不生效”的假象。
    _ignored = sorted({k for k in body.keys() if k not in allowed and k != "sources"}
                      | set(_dropped))
    _save_result = config.save(patch)
    if isinstance(_save_result, dict):
        _ignored = sorted(set(_ignored) | set(_save_result.get("ignored") or []))
    _agg_cache_clear()
    if patch.get("extension_enabled") is True:
        # 开启后要重建分类路由并刷新榜单，两者都是网络操作（单次最长 90s/60s）。
        # 不能放在请求路径里同步等待：管理页按钮会挂到两分半、超时后前端误判失败。
        # 这里只做微秒级的内存清理，网络刷新交给后台任务（与 _schedule_routes_refresh 同款）。
        try:
            catalog.reset()
        except Exception:
            _log.debug("extension reset failed", exc_info=True)

        async def _reload_extension_data() -> None:
            try:
                await asyncio.wait_for(
                    catalog.refresh_routes(config.enabled_sources()), timeout=90)
            except Exception:
                _log.info("extension routes reload incomplete", exc_info=True)
            try:
                await asyncio.wait_for(
                    chart_cache.refresh(force=True),
                    timeout=chartmod.REFRESH_TIMEOUT)
            except Exception:
                _log.info("extension charts reload incomplete", exc_info=True)
            _log.info("extension data reload finished")

        try:
            asyncio.create_task(_reload_extension_data())
        except Exception:
            _log.debug("extension reload schedule failed", exc_info=True)
    # 方案B 开关切换：即时启用/停用冠军线记忆持久化
    if "prewarm_mode" in patch:
        try:
            linepredict.set_persist(patch["prewarm_mode"] == "persist")
        except Exception:
            _log.debug("ext_set_config failed", exc_info=True)
            pass
    if sources_changed or "welfare_library_enabled" in patch:
        # 扩展库独立开关切换 → 立即重建分类路由（开=补建 ADULT 池，关=清掉），
        # 否则打开开关后扩展库卡要等下次路由过期才出现。
        _schedule_routes_refresh()
    if {"hgdj_enabled", "hgdj_url", "hgdj_cache_max_mb"} & patch.keys():
        # 红果剧场：开=拉起内嵌引擎并后台建库；关=停引擎；
        # 改缓存上限需重启引擎才生效（环境变量注入）。
        hgdjmod.invalidate_config_cache()
        if "hgdj_cache_max_mb" in patch and hgdjmod.embedded_mode():
            hongguo_engine.stop()
        hgdjmod.kick_refresh(force=bool(patch.get("hgdj_enabled")))
    return {"code": 0, "msg": "saved", "ignored_keys": _ignored}


@admin_router.post("/v/api/ext/subscription-proxy")
async def ext_set_subscription_proxy(request: Request):
    """设置/清空「仅拉取订阅资源」的代理（订阅配置/spider jar/DRPY脚本）。

    播放、搜索、CMS 探测不走此代理。body: {"proxy":"http://user:pass@host:port"或""}
    会即时保存并用该代理探测一次（拉一个轻量 URL），返回连通结果。
    """
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    px = str(body.get("proxy", "") or "").strip()
    ok, msg = config.set_subscription_proxy(px)
    if not ok:
        return JSONResponse({"code": 400, "msg": msg}, status_code=400)
    # 实测连通：经该代理拉一个小资源（默认 GitHub generate_204），失败也保存但提示
    test_ok, test_msg = False, ""
    import subfetch
    if px:
        try:
            import httpx as _httpx
            # 保留 verify=False：连通探测经用户自配代理发出，代理可能终结并
            # 重签 TLS；只判 200/204 是否可达，代理本身失败也保存、仅提示。
            with _httpx.Client(trust_env=False, verify=False, timeout=12,
                               proxy=px) as cli:
                rr = cli.get("https://www.gstatic.com/generate_204")
                test_ok = rr.status_code in (200, 204)
                test_msg = f"HTTP {rr.status_code}"
        except Exception as exc:  # noqa: BLE001
            _log.debug("ext_set_subscription_proxy failed", exc_info=True)
            test_msg = f"{type(exc).__name__}: {str(exc)[:100]}"
    return {"code": 0, "msg": "",
            "data": {"proxy": subfetch.subscription_proxy(),
                     "test_ok": (True if not px else test_ok),
                     "test_msg": ("直连（未设置代理）" if not px else test_msg)}}


@admin_router.post("/v/api/ext/junk-keywords")
async def ext_junk_keywords(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    if body.get("reset"):
        kws = config.reset_junk_keywords()
    else:
        kws = config.set_junk_keywords(body.get("keywords", []))
    _agg_cache_clear()
    return {"code": 0, "msg": "saved", "data": {"junk_keywords": kws}}


@admin_router.post("/v/api/ext/source-proxy")
async def ext_set_source_proxy(request: Request):
    """设置/清空「访问资源站取源」专用代理（搜索/分类/测速/解析；视频流仍直连）。

    issue #30：部分运营商直连资源站超时/被墙。保存后即时用该代理对一个内置源做
    一次轻量测速，返回连通结果（失败也保存，由用户自行决定）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    px = str(body.get("proxy", "") or "").strip()
    ok, msg = config.set_source_proxy(px)
    if not ok:
        return JSONResponse({"code": 400, "msg": msg}, status_code=400)
    # 代理模式：off/on/auto（缺省保持不变）
    if body.get("mode") is not None:
        mok, mmsg = config.set_source_proxy_mode(str(body.get("mode")))
        if not mok:
            return JSONResponse({"code": 400, "msg": mmsg}, status_code=400)
    mode = config.source_proxy_mode()
    # 切换模式或改代理时，清空 auto 学习到的"需代理主机"，避免旧判断残留
    netutil.clear_proxy_hosts()
    test_ok, test_msg = False, ""
    if px:
        try:
            import time as _t
            src = next((s for s in config.enabled_sources()
                        if s.get("api", "").startswith("http")), None)
            api = (src or {}).get("api", "")
            t0 = _t.monotonic()
            async with netutil.async_client(timeout=10.0, px=px) as cli:
                rr = await cli.get(api, params={"ac": "list", "pg": 1},
                                   headers={"User-Agent": "Mozilla/5.0"})
            ms = int((_t.monotonic() - t0) * 1000)
            test_ok = rr.status_code == 200
            test_msg = f"{(src or {}).get('name', api[:30])} HTTP {rr.status_code} / {ms}ms"
        except Exception as exc:  # noqa: BLE001
            _log.debug("ext_set_source_proxy failed", exc_info=True)
            test_msg = f"{type(exc).__name__}: {str(exc)[:100]}"
    return {"code": 0, "msg": "",
            "data": {"proxy": netutil.source_proxy(),
                     "mode": mode,
                     "test_ok": (True if not px else test_ok),
                     "test_msg": ("直连（未设置代理）" if not px else test_msg)}}


def _schedule_routes_refresh():
    from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    async def _run_after_current():
        # 刷新进行中时不能丢事件：连续“关→开”切换若把“开”丢掉，
        # 关状态的重建会先落地且再无重建，扩展库卡永远回不来。
        #
        # refresh_routes 自带单飞：并发时本次调用会搭上正在跑的那轮，返回的
        # 是**旧配置**的结果。旧实现等待 180s 后直接放弃，大库刷新超过 3 分钟
        # 时这次开关切换就永久丢了（只能等 6h 路由过期）。改为：调用后比对
        # 内存路由签名与当前配置，不一致就补跑，最多 3 轮。
        from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for attempt in range(3):
            try:
                await catalog.refresh_routes(config.enabled_sources())
            except Exception:  # noqa: BLE001
                _log.info("scheduled routes refresh incomplete (attempt %s)",
                          attempt + 1, exc_info=True)
            if catalog.state_matches(config.enabled_sources()):
                return
        _log.warning("scheduled routes refresh still stale after 3 attempts; "
                     "next refresh will retry")

    try:
        asyncio.create_task(_run_after_current())
    except Exception:
        _log.debug("_schedule_routes_refresh failed", exc_info=True)
        pass


@admin_router.post("/v/api/ext/source/add")
async def ext_source_add(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    ok, info = config.add_source(body.get("name", ""), body.get("api", ""),
                                 bool(body.get("enabled", True)),
                                 bool(body.get("standalone", False)))
    if not ok:
        return JSONResponse({"code": 400, "msg": info}, status_code=400)
    _agg_cache_clear()
    if body.get("standalone"):
        _schedule_routes_refresh()
    return {"code": 0, "msg": "added", "data": {"id": info}}


@admin_router.post("/v/api/ext/source/standalone")
async def ext_source_standalone(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("standalone"))
    target = next((s for s in config.all_sources() if s["id"] == sid), None)
    # >>> PRIVATE:DDUO
    if features.DDUO and target and target.get("xsrc") and target.get("kind") != "idj":
        return JSONResponse({"code": 400, "msg": "多多影视为非标准源，不支持独立媒体库"},
                            status_code=400)
    # <<< PRIVATE:DDUO
    ok, info = config.set_standalone(sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}


@admin_router.post("/v/api/ext/source/loose-filter")
async def ext_source_loose(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("loose_filter"))
    ok, info = config.set_loose_filter(sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    # 放宽规则变化要清掉该源作用域的页缓存，旧的过滤结果才不会残留
    try:
        with catalog._lock:
            stale = [k for k in catalog._page_cache if k[0] == sid]
        for k in stale:
            catalog._page_cache.pop(k, None)
            for buf in (catalog._dense, catalog._seen_guids,
                        catalog._scanned_page, catalog._dense_count):
                buf.pop(catalog._scope_key(sid, k[1]), None)
    except Exception:
        _log.debug("ext_source_loose failed", exc_info=True)
        pass
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}


# >>> PRIVATE:ADULT
@admin_router.post("/v/api/ext/source/adult")
async def ext_source_adult(request: Request):
    from app import _schedule_routes_refresh, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = body.get("id", "")
    on = bool(body.get("adult"))
    target = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not target:
        return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
    if on and not target.get("standalone"):
        return JSONResponse({"code": 400, "msg": "请先把该源设为独立媒体库"}, status_code=400)
    ok, info = config.set_adult(sid, on)
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok"}
# <<< PRIVATE:ADULT


@admin_router.post("/v/api/ext/source/delete")
async def ext_source_delete(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    ok, info = config.remove_source(body.get("id", ""))
    if not ok:
        return JSONResponse({"code": 404, "msg": info}, status_code=404)
    _agg_cache_clear()
    _schedule_routes_refresh()
    return {"code": 0, "msg": "deleted"}


@admin_router.post("/v/api/ext/source/restore")
async def ext_source_restore(request: Request):
    from app import _agg_cache_clear, _AGG_CACHE, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    config.restore_builtin()
    _agg_cache_clear()
    return {"code": 0, "msg": "restored"}


@admin_router.post("/v/api/ext/source/refresh")
async def ext_source_refresh(request: Request):
    """刷新站点列表：重建分类路由 + 清空搜索/聚合缓存，返回最新健康画像。

    用途：用户批量改启用/停用、改接口地址、或发现「海量片库」分类不对时，
    不必重启插件——一次调用把派生数据全部对齐到当前配置。

    body:
      scope   "routes"（默认，只重建路由）/ "all"（再清搜索缓存+重载配置）
      probe   bool，为 True 时顺带并发探活所有已启用源（较慢，默认 False）

    返回：
      sources      当前源列表（id/name/api/enabled/standalone/kind/priority）
      counts       total / enabled / standalone
      health       每个源的健康等级（0 健康 / 1 慢 / 2 高失败率 / 3 冷却中）
      routes       catalog 重建结果（分类数、耗时）
      elapsed_ms   整体耗时
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401
    t0 = time.perf_counter()
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        body = {}
    if not isinstance(body, dict):
        body = {}
    scope = str(body.get("scope") or "routes").lower()
    do_probe = bool(body.get("probe"))

    # 1) 强制重载配置文件：用户在容器外手改了 config.json 也能生效。
    if scope == "all":
        try:
            config.load()
        except Exception:  # noqa: BLE001
            _log.debug("refresh: config.load failed", exc_info=True)

    # 2) 清缓存：配置变了，旧的搜索结果/聚合结果一律不再可信。
    cleared = {}
    try:
        _agg_cache_clear()
        cleared["search"] = True
    except Exception:  # noqa: BLE001
        cleared["search"] = False
    try:
        _agg_cache_clear()
        cleared["agg"] = True
    except Exception:  # noqa: BLE001
        cleared["agg"] = False

    # 3) 重建分类路由（海量片库按站点分类深翻要用）。
    #    这一步要拉每个 CMS 源的分类表 + 每类探一个代表叶子，站点多时会
    #    跑很久（18 个源实测约 6s，几百个源更久）。用户点「刷新」通常只想
    #    让列表/缓存对齐，不该被网络拖着等，所以给个短超时：超时就先返回，
    #    后台继续跑完（catalog 内部有 _refreshing 去重，不会叠加多轮）。
    routes_info: dict = {}
    refresh_timeout = 3.0
    try:
        refresh_timeout = float(body.get("routes_timeout") or 3.0)
    except (TypeError, ValueError):
        pass
    refresh_timeout = max(0.0, min(60.0, refresh_timeout))
    try:
        routes_info = await asyncio.wait_for(
            catalog.refresh_routes(config.enabled_sources()),
            timeout=refresh_timeout) or {}
    except asyncio.TimeoutError:
        # 后台补跑：这里不能直接 await，起个任务就走。
        routes_info = {"pending": True, "timeout_s": refresh_timeout}
        _schedule_routes_refresh()
    except Exception as exc:  # noqa: BLE001
        _log.debug("refresh: refresh_routes failed", exc_info=True)
        routes_info = {"error": f"{type(exc).__name__}: {exc}"[:200]}

    # 4) 可选：并发探活（复用现有探活实现，慢，默认关）。
    if do_probe:
        try:
            await source_probe.start(config.enabled_sources(), limit=0)
            await asyncio.wait_for(source_probe.wait(), timeout=120)
        except Exception:  # noqa: BLE001
            _log.debug("refresh: probe failed", exc_info=True)

    # 5) 汇总：源列表 + 健康画像。
    sources = config.all_sources()
    overrides = config.read("source_priority") or {}
    snap = {}
    try:
        snap = sourcehealth.snapshot()
    except Exception:  # noqa: BLE001
        _log.debug("refresh: health snapshot failed", exc_info=True)
    out_sources = []
    for s in sources:
        st = snap.get(s.get("id") or "") or {}
        out_sources.append({
            "id": s.get("id"), "name": s.get("name"), "api": s.get("api"),
            "enabled": bool(s.get("enabled")),
            "standalone": bool(s.get("standalone")),
            "kind": s.get("kind") or "cms",
            "builtin": bool(s.get("builtin")),
            "priority": providers.source_priority(s, overrides),
            "grade": st.get("grade"),
            "samples": st.get("samples", 0),
            "success_rate": st.get("success_rate"),
            "avg_latency": st.get("avg_latency"),
        })
    return {"code": 0, "msg": "", "data": {
        "sources": out_sources,
        "counts": {
            "total": len(out_sources),
            "enabled": sum(1 for s in out_sources if s["enabled"]),
            "standalone": sum(1 for s in out_sources if s["standalone"]),
        },
        "health": snap,
        "routes": routes_info,
        "cleared": cleared,
        "elapsed_ms": int((time.perf_counter() - t0) * 1000),
    }}


@admin_router.post("/v/api/ext/source/diagnose")
async def ext_source_diagnose(request: Request):
    from app import config  # noqa: E402
    from source_diagnostics import diagnose_cms
    body = await request.json()
    sid = body.get("id")
    src = next((s for s in config.all_sources() if s.get("id") == sid), None)
    if src is None:
        src = {"id": sid or "custom", "name": body.get("name") or "custom",
               "api": body.get("api") or ""}
    if not src.get("api"):
        return JSONResponse({"code": 400, "msg": "缺少 api"}, status_code=400)
    data = await diagnose_cms(src, str(body.get("keyword") or "庆余年")[:80])
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/t4/diagnose")
async def ext_t4_diagnose(request: Request):
    from app import ext_client, t4_service, config  # noqa: E402
    from t4_diagnostics import diagnose
    body = await request.json()
    sid = str(body.get("id") or "")
    source = next((s for s in config.all_sources()
                   if s.get("id") == sid and s.get("kind") == "t4"), None)
    if source is None:
        return JSONResponse({"code": 404, "msg": "T4源不存在"}, status_code=404)
    data = await diagnose(t4_service, ext_client(request), source,
                          str(body.get("guid") or ""))
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/source/test")
async def ext_source_test(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    api = (body.get("api") or "").strip()
    sid = body.get("id")
    src = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not api and sid:
        if not src:
            return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
        api = src["api"]
    keyword = (body.get("keyword") or "庆余年").strip()
    # >>> PRIVATE:DDUO
    if features.DDUO:
        xsrc = next((s for s in config.all_sources() if s.get("xsrc")
                     and (s["id"] == sid or (not sid and s["api"] == api))), None)
        if xsrc:
            result = await providers.dduo_probe_source(xsrc, keyword=keyword)
            return {"code": 0, "msg": "", "data": result}
    # <<< PRIVATE:DDUO
    result = await providers.probe_source(api, keyword=keyword, source=src)
    return {"code": 0, "msg": "", "data": result}


@admin_router.post("/v/api/ext/source/test-all")
async def ext_source_test_all(request: Request):
    """并发探测全部源，返回 [{id,name,...result}]。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    sem = asyncio.Semaphore(4)  # 有界并发（移植上游 beta.4，B10）

    async def one(s):
        async with sem:
            r = await providers.probe_source(s["api"], source=s)
            # >>> PRIVATE:DDUO
            if features.DDUO and s.get("xsrc"):
                r = await providers.dduo_probe_source(s)
            # <<< PRIVATE:DDUO
            r.update(id=s["id"], name=s["name"], enabled=bool(s.get("enabled")),
                     builtin=bool(s.get("builtin")))
            return r
    results = await asyncio.gather(*[one(s) for s in config.all_sources()],
                                   return_exceptions=True)
    out = [r for r in results if isinstance(r, dict)]
    return {"code": 0, "msg": "", "data": out}


# ---------------- CMS 源批量体检（移植上游 v0.2.71） ----------------
@admin_router.post("/v/api/ext/source/health-check")
async def ext_source_health_check(request: Request):
    """用常见热门关键词批量检测纯 CMS 资源站有效性。

    任一热门词搜到结果即有效；全部搜不到才判失效，并把失效源写入源健康画像
    （record False 累积触发熔断），起播/竞速自动跳过。仅检测纯苹果 CMS 源，
    爬虫/小雅等专有源不走此检测。"""
    from app import _source_health_enabled, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_source_health_check failed", exc_info=True)
        body = {}
    # 限制并发，避免一次性打爆源站
    try:
        concurrency = max(1, min(8, int(body.get("concurrency") or 4)))
    except (TypeError, ValueError):
        concurrency = 4
    # 2026-11-13：源健康检查同样覆盖【全部源】（原来只挑纯 CMS，
    # spider/drpy/t4/catvod 全被跳过 → 那些源的健康画像永远是空的）。
    targets = list(config.all_sources())
    sem = asyncio.Semaphore(concurrency)

    async def one(s):
        from app import _source_health_enabled  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        async with sem:
            try:
                r = await providers.probe_any_source(s)
            except Exception as exc:  # noqa: BLE001
                _log.debug("one failed", exc_info=True)
                # 网络层失败不代表站点失效，返回 None 表示「未定论」，
                # 否则一次 DNS 抖动就会把成批源报成 dead 并自动禁用。
                net = providers._is_net_layer_error(exc)
                r = {"alive": None if net else False, "ok": not net, "status": 0,
                     "elapsed_ms": 0, "count": 0, "sample": "",
                     "error": type(exc).__name__, "hit": "", "tried": [],
                     "reason": ("网络层失败，未定论" if net
                                else f"探测异常：{type(exc).__name__}")}
            sk = sourcehealth.source_key_of(s.get("id"), s) or s.get("id", "")
            # 回写源健康：仅明确的有效/失效才累计；可访问但无基准热门命中
            # （alive=None）不进入播放熔断，避免误伤小众正常源（上游 B11）。
            if sk and _source_health_enabled() \
                    and r.get("alive") is not None:
                sourcehealth.record(sk, bool(r.get("alive")),
                                    (r.get("elapsed_ms") or 0) / 1000.0)
            # >>> PRIVATE:AUTOHEAL 探活失败自动禁用（2026-11-13）
            # 只有在【明确判定失效】（alive is False，接口可达但搜不到任何结果）
            # 时才自动禁用；alive=None（不可达/无运行时）不动，避免误禁。
            auto_disabled = False
            if body.get("auto_disable", True) and r.get("alive") is False:
                try:
                    if config.set_source_enabled(str(s.get("id")), False):
                        auto_disabled = True
                        _log.info("auto disable dead source id=%s",
                                  s.get("id"))
                except Exception:  # noqa: BLE001
                    _log.debug("auto disable failed", exc_info=True)
            # <<< PRIVATE:AUTOHEAL
            # >>> PRIVATE:RISK 风险源自动禁用（2026-11-13）
            # CMS/TVBox 源导入路径没有 risk 字段（只有爬虫源有），这里用同一
            # 套关键词兜底判定；风险源即便探活通过也禁用，避免拖慢聚合或在
            # 缺登录态时报错。
            if body.get("auto_disable_risk", True) and not auto_disabled:
                try:
                    if providers.source_is_risky(s):
                        if config.set_source_enabled(str(s.get("id")), False):
                            auto_disabled = True
                            _log.info("auto disable risky source id=%s",
                                      s.get("id"))
                except Exception:  # noqa: BLE001
                    _log.debug("risk disable failed", exc_info=True)
            # <<< PRIVATE:RISK
            return {
                "id": s.get("id"), "name": s.get("name", ""),
                # alive 三态：True 可用 / False 失效 / None 未定论（网络层失败）
                "alive": r.get("alive"), "hit": r.get("hit", ""),
                "tried": r.get("tried", []), "count": r.get("count", 0),
                "elapsed_ms": r.get("elapsed_ms", 0),
                "status": r.get("status", 0), "error": r.get("error", ""),
                "reason": r.get("reason", ""),
                "dead": sourcehealth.is_dead(sk) if sk else False,
                "auto_disabled": auto_disabled,
            }

    results = await asyncio.gather(*[one(s) for s in targets])
    # 三态统计：alive=True 才算可用，alive=None 单列「未定论」，不混进失效。
    alive_n = sum(1 for r in results if r["alive"] is True)
    unknown_n = sum(1 for r in results if r["alive"] is None)
    disabled_n = sum(1 for r in results if r.get("auto_disabled"))
    return {"code": 0, "msg": "", "data": {
        "total": len(results), "alive": alive_n,
        "dead": len(results) - alive_n - unknown_n,
        "unknown": unknown_n,
        "auto_disabled": disabled_n,
        "keywords": list(providers.PROBE_HOT_KEYWORDS),
        "results": results}}


# ---------------- CMS 源批量探活（移植上游 beta.3，B9） ----------------
@admin_router.post("/v/api/ext/source/probe/start")
async def ext_source_probe_start(request: Request):
    """启动可取消的 CMS 源批量探活（默认并发 4，实时进度）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import source_probe as _probe
    try:
        body = await request.json()
    except Exception:
        _log.debug("ext_source_probe_start failed", exc_info=True)
        body = {}
    try:
        concurrency = max(1, min(8, int(body.get("concurrency") or 4)))
    except (TypeError, ValueError):
        concurrency = 4
    # scope=all 全源探活（默认，含已禁用源）；scope=suspect 只探「疑似失效」
    # （从未成功且样本 >= 3）—— 2026-11-27 P2：全源探活 175 个源太慢且健康源
    # 白探一遍；复活探测只打死源，成功即画像归零自动复活（源站换域名恢复的
    # 情况下不用等 1 小时退避窗口）。复活探测不删源：失败只推进退避级别。
    scope = str(body.get("scope") or "all").strip().lower()
    if scope == "suspect":
        snap = sourcehealth.snapshot()
        suspects = {k for k, v in snap.items()
                    if (v.get("samples") or 0) >= 3
                    and not (v.get("last_ok") or 0)}
        targets = [s for s in config.all_sources()
                   if str(s.get("id") or "") in suspects]
        return {"code": 0, "msg": "", "data": await _probe.start(
            targets, concurrency=concurrency, limit=0,
            disable_sink=None)}
    # 2026-11-13：探活覆盖【全部源】（含已禁用），不只纯 CMS ——
    # 原实现只挑 _is_pure_cms，spider/drpy/t4/catvod/xsrc 全被跳过，
    # 用户看到的「探活不全」即此。已禁用源也探，便于发现恢复可用的源。
    targets = list(config.all_sources())

    def _disable(sid: str) -> None:
        """探活判定失效/危险 → 直接从源列表删除（用户要求删而非禁）。"""
        if not sid:
            return
        config.remove_source(sid)

    return {"code": 0, "msg": "", "data": await _probe.start(
        targets, concurrency=concurrency, limit=0,
        disable_sink=_disable)}


@admin_router.get("/v/api/ext/source/probe/status")
async def ext_source_probe_status():
    """批量探活实时进度（700ms 轮询；已完成结果保留）。"""
    import source_probe as _probe
    return {"code": 0, "msg": "", "data": _probe.status()}


@admin_router.post("/v/api/ext/source/probe/cancel")
async def ext_source_probe_cancel():
    """中止批量探活（已完成结果保留）。"""
    import source_probe as _probe
    return {"code": 0, "msg": "", "data": _probe.cancel()}


def _is_pure_cms(s: dict) -> bool:
    """纯苹果 CMS 源（非 jar 爬虫 / 小雅 / dduo / DRPY / T4）。
    移植上游 v0.2.69/71（CMS 源导入/导出、批量体检共用）。"""
    if s.get("spider_src") or s.get("catvod") \
            or s.get("xsrc") or s.get("drpy") or s.get("t4"):
        return False
    if str(s.get("id", "")).startswith(("spider-", "drpy-", "t4-")):
        return False
    return bool(str(s.get("api", "")).startswith(("http://", "https://")))


# ---------------- CMS 源导入 / 导出（移植上游 v0.2.69） ----------------
@admin_router.get("/v/api/ext/source/export",
                  dependencies=[Depends(_require_admin)])
async def ext_source_export():
    """导出纯 CMS 源为可移植 JSON（只含名称/接口/启用/独立库/非过滤等通用字段，
    不含 id/内置标记，便于跨设备导入；jar/小雅等不属本页范围）。"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    out = []
    idj = []
    for s in config.all_sources():
        if str(s.get("kind") or "") == "idj":
            idj.append({k: s.get(k) for k in (
                "id", "name", "api", "kind", "enabled", "standalone",
                "_script_key", "type", "adult", "permissions", "settings")
                if k in s})
            continue
        if not _is_pure_cms(s):
            continue
        out.append({
            "name": s.get("name", ""), "api": s.get("api", ""),
            "enabled": bool(s.get("enabled", True)),
            "standalone": bool(s.get("standalone", False)),
            "loose_filter": bool(s.get("loose_filter", False)),
        })
    scripts: dict[str, str] = {}
    if idj:
        try:
            import idj as _idjmod
            idj, scripts = _idjmod.export_payload(idj)
        except Exception:  # noqa: BLE001
            _log.debug("source export: idj payload failed", exc_info=True)
    return {"code": 0, "msg": "", "data": {
        "version": 3, "sources": out, "idj_sources": idj,
        "idj_scripts": scripts}}


# >>> PRIVATE:IDJ
@admin_router.post("/v/api/ext/source/import-idj")
async def ext_import_idj(request: Request):
    """导入 idj1 插件订阅或 .idjplugin 整包。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache
    import idj as idjmod
    body = await request.json()
    try:
        if body.get("url"):
            res = await asyncio.to_thread(
                idjmod.import_subscription, str(body["url"]).strip())
        elif body.get("text"):
            text = str(body["text"])
            if text.lstrip().startswith("{"):
                obj = idjmod._loads_json(text, "粘贴/上传内容")
                if isinstance(obj, dict) and "plugins" in obj:
                    res = await asyncio.to_thread(
                        idjmod.import_subscription, "", text=text)
                else:
                    # 文件上传时带文件名，manifest 无 name 时作显示名兜底
                    res = {"items": await asyncio.to_thread(
                        idjmod.import_bundle, text,
                        str(body.get("name") or "").strip()[:60])}
            else:
                res = await asyncio.to_thread(
                    idjmod.import_subscription, "", text=text)
        else:
            return JSONResponse({"code": 400, "msg": "需提供 url 或 text"}, status_code=400)
        rows = idjmod.remote_sources()
        result = cfgmod.config.import_idj_sources(rows)
        _agg_cache_clear(); _schedule_routes_refresh()
        return {"code": 0, "msg": "", "data": {"import": res, "sources": result}}
    except Exception as exc:
        _log.debug("ext_import_idj failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": f"idj 导入失败：{type(exc).__name__}: {exc}"}, status_code=502)


@admin_router.get("/v/api/ext/idj/status")
async def ext_idj_status():
    """已安装 idj1 插件列表（含未启用）+ 已保存订阅源，供管理页展示。"""
    import idj as _idjmod
    plugins = _idjmod.remote_status()
    return {"code": 0, "msg": "", "data": {
        "plugins": plugins,
        "subscriptions": _idjmod.subscriptions(),
        "standalone_count": sum(1 for p in plugins if p.get("standalone")),
    }}


@admin_router.post("/v/api/ext/idj/subscription-update")
async def ext_idj_subscription_update(request: Request):
    """一键更新已保存的订阅源（body.url 指定单个，空则全部）。"""
    from app import _agg_cache_clear, _schedule_routes_refresh
    import idj as idjmod
    body = await request.json() or {}
    url = str(body.get("url") or "").strip()
    urls = [url] if url else [s["url"] for s in idjmod.subscriptions()]
    if not urls:
        return JSONResponse(
            {"code": 400, "msg": "没有已保存的订阅源，先按 URL 导入一次"},
            status_code=400)
    results = []
    for u in urls:
        try:
            res = await asyncio.to_thread(idjmod.import_subscription, u)
            results.append({"url": u, "ok": True, "import": res})
        except Exception as exc:  # noqa: BLE001 单个订阅失败不影响其余
            _log.debug("ext_idj_subscription_update failed: %s", u,
                       exc_info=True)
            results.append({"url": u, "ok": False, "error": str(exc)[:200]})
    rows = idjmod.remote_sources()
    result = cfgmod.config.import_idj_sources(rows)
    _agg_cache_clear(); _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"results": results,
                                           "sources": result}}


@admin_router.post("/v/api/ext/idj/subscription-remove")
async def ext_idj_subscription_remove(request: Request):
    """删除一条订阅源记录（不删已装插件）。"""
    body = await request.json() or {}
    import idj as _idjmod
    if not _idjmod.remove_subscription(str(body.get("url") or "")):
        return JSONResponse({"code": 400, "msg": "未知订阅源"},
                            status_code=400)
    return {"code": 0, "msg": "", "data": {"ok": True}}


@admin_router.post("/v/api/ext/idj/bulk-toggle")
async def ext_idj_bulk_toggle(request: Request):
    """批量启停：{keys:[...], enabled} 或 {scope:"unhealthy", enabled:false}。"""
    body = await request.json() or {}
    import idj as _idjmod
    if str(body.get("scope") or "") == "unhealthy":
        keys = _idjmod.unhealthy_keys()
    else:
        keys = [str(k) for k in (body.get("keys") or []) if str(k or "")]
    if not keys:
        return {"code": 0, "msg": "", "data": {"done": 0, "failed": []}}
    data = _idjmod.bulk_set_enabled(keys, bool(body.get("enabled")))
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/idj/health-probe")
async def ext_idj_health_probe(request: Request):
    """健康探测：逐个插件 search 探活（总预算 90 秒，探不完的跳过）。"""
    body = await request.json() or {}
    import idj as _idjmod
    keys = [str(k) for k in (body.get("keys") or []) if str(k or "")] or None
    data = await asyncio.to_thread(_idjmod.health_probe, keys)
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/idj/dedupe")
async def ext_idj_dedupe():
    """清理同插件 id 的重复份（旧版升版遗留），每组保留一份。"""
    import idj as _idjmod
    data = _idjmod.dedupe_existing()
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/idj/standalone-clear")
async def ext_idj_standalone_clear():
    """一键取消全部 idj 独立库标记。"""
    import idj as _idjmod
    data = _idjmod.clear_standalone()
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": data}


@admin_router.post("/v/api/ext/idj/remote-toggle")
async def ext_idj_remote_toggle(request: Request):
    body = await request.json() or {}
    import idj as _idjmod
    if not _idjmod.set_remote_enabled(str(body.get("key") or ""), bool(body.get("enabled"))):
        return JSONResponse({"code": 400, "msg": "未知插件或脚本未就绪"}, status_code=400)
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"ok": True}}


@admin_router.post("/v/api/ext/idj/remote-remove")
async def ext_idj_remote_remove(request: Request):
    body = await request.json() or {}
    import idj as _idjmod
    if not _idjmod.remove_remote(str(body.get("key") or "")):
        return JSONResponse({"code": 400, "msg": "未知插件"}, status_code=400)
    from app import _schedule_routes_refresh  # noqa: E402
    _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"ok": True}}


# <<< PRIVATE:IDJ
@admin_router.post("/v/api/ext/source/import-file")
async def ext_source_import_file(request: Request):
    """从导出的 JSON（或含 sources 数组的兼容结构）批量导入纯 CMS 源。
    自动去重（按规范化 API），返回新增/跳过计数；jar/爬虫条目忽略并计数。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    raw = body.get("sources")
    if raw is None and isinstance(body.get("data"), dict):
        raw = body["data"].get("sources")
    idj_raw = body.get("idj_sources")
    if idj_raw is None and isinstance(body.get("data"), dict):
        idj_raw = body["data"].get("idj_sources")
    idj_scripts = body.get("idj_scripts")
    if idj_scripts is None and isinstance(body.get("data"), dict):
        idj_scripts = body["data"].get("idj_scripts")
    if not isinstance(raw, list):
        return JSONResponse({"code": 400, "msg": "JSON 需含 sources 数组"},
                            status_code=400)
    added, skipped, noncms = 0, 0, 0
    idj_report = {"candidates": 0, "added": 0, "updated": 0, "added_names": []}
    if isinstance(idj_raw, list) and idj_raw:
        rows = [x for x in idj_raw if isinstance(x, dict)]
        # 先按导出包恢复脚本与 registry（带 site 元数据），再注册资源站行；
        # site/script_b64 不写进 config（脚本正文不进配置文件）。
        try:
            import idj as _idjmod
            _idjmod.import_payload(rows, idj_scripts or {})
        except Exception:  # noqa: BLE001
            _log.debug("import-file: idj payload restore failed", exc_info=True)
        clean_rows = []
        for x in rows:
            y = dict(x)
            y.pop("site", None)
            y.pop("script_b64", None)
            clean_rows.append(y)
        idj_report = config.import_idj_sources(
            clean_rows)
    for it in raw:
        if not isinstance(it, dict):
            continue
        api = str(it.get("api", "")).strip()
        name = str(it.get("name", "")).strip()
        if not api.startswith(("http://", "https://")):
            noncms += 1
            continue
        # 兼容 TVBox 形态：带 jar/csp/type!=0/1 的不当作纯 CMS
        if it.get("jar") or str(it.get("type", "")).strip() not in ("", "0", "1", 0, 1):
            noncms += 1
            continue
        ok, _info = config.add_source(
            name, api, bool(it.get("enabled", True)),
            bool(it.get("standalone", False)))
        if ok:
            added += 1
            if it.get("loose_filter"):
                # fork 适配：上游的 config.save({sid: {...}}) 在本 fork 是
                # no-op（save 只认已有顶层键），改用 fork 已有的 set_loose_filter。
                try:
                    sid = config.make_custom_id(api)
                    config.set_loose_filter(sid, True)
                except Exception:
                    _log.debug("ext_source_import_file failed", exc_info=True)
                    pass
        else:
            skipped += 1
    _agg_cache_clear()
    if added or idj_report.get("added") or idj_report.get("updated"):
        _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {"added": added, "skipped": skipped,
                                            "ignored_noncms": noncms,
                                            "idj": idj_report}}


@admin_router.post("/v/api/ext/source/update")
async def ext_source_update(request: Request):
    """编辑资源站名称 / 订阅(API)链接。自定义源可改链接（id 随地址哈希重建），
    内置源仅允许改名。改后清搜索缓存并刷新海量库路由。"""
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    sid = str(body.get("id", ""))
    cur = next((s for s in config.all_sources() if s["id"] == sid), None)
    if not cur:
        return JSONResponse({"code": 404, "msg": "源不存在"}, status_code=404)
    name = body.get("name") if body.get("name") is not None else None
    api = body.get("api") if body.get("api") is not None else None
    try:
        ok, info = config.update_source(sid, name=name, api=api)
    except Exception as exc:
        _log.debug("ext_source_update failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)}, status_code=500)
    if not ok:
        return JSONResponse({"code": 400, "msg": info}, status_code=400)
    _agg_cache_clear()
    _schedule_routes_refresh()
    return {"code": 0, "msg": "ok", "data": {"id": info}}


@admin_router.post("/v/api/ext/source/import-tvbox")
async def ext_import_tvbox(request: Request):
    """导入 TVBox 配置中的 CMS 与远程 T4 源。

    入参：{url?} 或 {text?}，外加 standalone（可选）。对候选源做轻量探测，
    CMS 探测通过后导入；T4 只登记来源，不预运行插件。
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import tvbox as tvboxmod
    body = await request.json()
    standalone = bool(body.get("standalone"))
    try:
        if body.get("url"):
            sites, _subs = await tvboxmod.load_remote(str(body["url"]).strip())
        elif body.get("text"):
            cfg = tvboxmod.parse_config_text(str(body["text"]))
            if not cfg:
                return JSONResponse({"code": 400, "msg": "无法解析配置（需为 JSON 或其 base64）"},
                                    status_code=400)
            sites = tvboxmod.extract_sites(cfg)
        else:
            return JSONResponse({"code": 400, "msg": "缺少 url 或 text"}, status_code=400)
    except Exception as exc:
        _log.debug("ext_import_tvbox failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": f"获取配置失败：{type(exc).__name__}"},
                            status_code=502)

    candidates: list[dict] = []
    t4_candidates: list[dict] = []
    seen_api: set[str] = set()
    skipped: list[str] = []
    for s in sites:
        status, norm = tvboxmod.classify_site(s)
        if status == "add_t4":
            t4_candidates.append(norm)
            continue
        if not norm:
            nm = str(s.get("name") or s.get("key") or s.get("api") or "未命名")
            if nm not in skipped:
                skipped.append(nm[:20])
            continue
        key = norm["api"].rstrip("/").lower()
        if key in seen_api:
            continue
        seen_api.add(key)
        candidates.append(norm)

    existing = {s.get("api", "").rstrip("/").lower() for s in config.all_sources()}
    added_names, dup = [], 0
    # 并发探测，最多导入 40 个可用源，避免一次性拉爆
    sem = asyncio.Semaphore(8)

    async def check(c):
        async with sem:
            try:
                probe = await asyncio.wait_for(
                    providers.probe_source(c["api"], timeout=8.0), timeout=10)
            except Exception:
                _log.debug("check failed", exc_info=True)
                probe = {"ok": False}
            return c, probe

    checked = await asyncio.gather(*[check(c) for c in candidates[:60]])
    for c, probe in checked:
        key = c["api"].rstrip("/").lower()
        if key in existing:
            dup += 1
            continue
        if not probe.get("ok"):
            skipped.append(c["name"][:20])
            continue
        ok, info = config.add_source(c["name"], c["api"], True, standalone)
        if ok:
            added_names.append(c["name"])
            existing.add(key)
        else:
            dup += 1
        if len(added_names) >= 40:
            break
    t4_report = config.import_t4_sources(t4_candidates)
    if added_names or t4_report["added"]:
        _agg_cache_clear()
        if standalone:
            _schedule_routes_refresh()
        else:
            # 新源加入后也刷新一次聚合路由，便于海量库覆盖
            _schedule_routes_refresh()
    return {"code": 0, "msg": "", "data": {
        "scanned": len(sites),
        "candidates": len(candidates),
        "added": len(added_names) + t4_report["added"],
        "added_names": added_names + t4_report["added_names"],
        "t4": t4_report,
        "duplicate": dup,
        "skipped": len(skipped),
        "skipped_detail": skipped[:40],
    }}


@admin_router.post("/v/api/ext/source/import-subscription")
async def ext_import_subscription(request: Request):
    """统一导入 TVBox / 影视仓 / OK影视 订阅（一个入口，自动分类、导入即可用）。

    入参：{url?} 或 {text?}，可选 standalone（CMS 源是否同时作独立媒体库）。

    一份订阅一次解析，按运行时分流：
      - 标准苹果CMS（type 0/1）：轻量探测通过后加入自定义源，立即可搜可播；
      - csp_*Guard 加固源：已移除，归入跳过并给出原因；
      - 其余爬虫 / 网盘 / 直播：跳过并给出原因。
    返回分类报告。
    """
    from app import _agg_cache_clear, _AGG_CACHE, _schedule_routes_refresh, _search_cache, app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import tvbox as tvboxmod
    body = await request.json()
    standalone = bool(body.get("standalone"))

    try:
        if body.get("builtin"):
            # 内置推荐订阅（如一键导入饭太硬）：在 tvbox 内完成多镜像尝试与解密。
            _builtin = str(body["builtin"]).strip().lower()
            if _builtin == "fantaiying":
                raw_sites, _spider, _base, _used = await tvboxmod.load_fantaiying()
                _subs, _rules = 0, []
            elif _builtin in ("cat_lite", "catlite", "mao_lite"):
                # 内置轻量猫源：纯苹果CMS，无 jar/爬虫，零运行时，full/lite 通用。
                raw_sites, _spider, _base, _used = tvboxmod.load_cat_lite_sync()
                _subs, _rules = 0, []
            else:
                return JSONResponse({"code": 400, "msg": f"未知内置订阅：{_builtin}"},
                                    status_code=400)
        elif body.get("url"):
            raw_sites, _subs, _spider, _base, _rules = await tvboxmod.load_subscription_full(
                url=str(body["url"]).strip())
        elif body.get("text"):
            raw_sites, _subs, _spider, _base, _rules = await tvboxmod.load_subscription_full(
                text=str(body["text"]))
        else:
            return JSONResponse({"code": 400, "msg": "缺少 url 或 text"},
                                status_code=400)
    except Exception as exc:
        _log.debug("ext_import_subscription failed", exc_info=True)
        return JSONResponse({"code": 502,
                             "msg": f"获取/解析订阅失败：{type(exc).__name__}"},
                            status_code=502)

    # 合并订阅自带的 m3u8 去广告规则（TVBox/OK影视 Pro rules），去重持久化
    ad_rules_added = 0
    try:
        import adfilter as _adfilter
        ad_rules_added = _adfilter.merge_subscription_rules(_rules or [])
    except Exception:
        _log.info("merge ad rules failed", exc_info=True)

    groups = tvboxmod.classify_subscription(raw_sites, _spider, _base)
    t4_report = config.import_t4_sources(groups.get("t4", []))
    cms_cands = groups["cms"]
    drpy_items = groups.get("drpy", [])
    skipped = list(groups["skipped"])

    # ---------- 苹果 CMS：并发探测，通过即加入并启用 ----------
    existing = {s.get("api", "").rstrip("/").lower() for s in config.all_sources()}
    cms_added, cms_dup = [], 0
    cms_failed: list[str] = []
    sem = asyncio.Semaphore(8)

    async def _probe(c):
        async with sem:
            try:
                pr = await asyncio.wait_for(
                    providers.probe_source(c["api"], timeout=8.0), timeout=10)
            except Exception:
                _log.debug("_probe failed", exc_info=True)
                pr = {"ok": False}
            return c, pr

    checked = await asyncio.gather(*[_probe(c) for c in cms_cands[:80]])
    for c, pr in checked:
        key = c["api"].rstrip("/").lower()
        if key in existing:
            cms_dup += 1
            continue
        if not pr.get("ok"):
            cms_failed.append(c["name"][:20])
            continue
        ok, _info = config.add_source(c["name"], c["api"], True, standalone)
        if ok:
            cms_added.append(c["name"])
            existing.add(key)
        else:
            cms_dup += 1
        if len(cms_added) >= 60:
            break
    for nm in cms_failed:
        tag = nm + "|探测不可达"
        if not any(x.get("name") == nm and x.get("reason") == "探测不可达"
                   for x in skipped):
            skipped.append({"name": nm, "reason": "探测不可达"})

    # ---------- 导入后复核：失效源自动删除 + 风险源删除 ----------
    # 1) 风险源（网盘类）：即便能跑也默认拖慢聚合、缺登录态即报错 —— 直接删。
    # 2) 本轮新增但探活已失效的源：从配置里删掉（不是禁用）。
    deleted: list[dict] = []
    try:
        from tvbox import _PAN_API as _RISK_RE  # 风险源特征（网盘类）
        import re as _re
        risky = [s for s in config.all_sources()
                 if _RISK_RE.search(str(s.get("api") or ""))]
        if risky:
            gone = config.remove_sources([s.get("api") or "" for s in risky])
            for s in risky:
                deleted.append({"name": s.get("name") or "", "api": s.get("api") or "",
                                "reason": "风险源（网盘类），已自动删除"})
            try:
                config.load()
            except Exception:
                _log.debug("ext_import_subscription failed", exc_info=True)
    except Exception:
        _log.debug("ext_import_subscription failed", exc_info=True)
        pass

    # ---------- 远程 drpyS（CSP Jar 爬虫已移除） ----------
    drpy_report = None
    # >>> PRIVATE:DRPY
    if features.DRPY and drpy_items:
        import drpy as _drpym
        try:
            res = await asyncio.to_thread(_drpym.import_remote, drpy_items, "smart")
            drpy_report = {"added": res["added"], "updated": res["updated"],
                           "items": res["items"]}
        except Exception as exc:  # noqa: BLE001
            _log.debug("ext_import_subscription failed", exc_info=True)
            drpy_report = {"error": f"远程DRPY导入失败：{type(exc).__name__}"}
        try:
            config.load()
        except Exception:
            _log.debug("ext_import_subscription failed", exc_info=True)
            pass
    elif drpy_items:
        drpy_report = {"skipped_build": True}
    # <<< PRIVATE:DRPY

    if cms_added or t4_report["added"] \
            or (drpy_report and drpy_report.get("added")):
        _agg_cache_clear()
        _schedule_routes_refresh()

    # 订阅登记（移植上游 beta.3，B8）：url 导入成功后记入刷新调度，失败保留旧源；
    # text/builtin 导入不登记（无稳定刷新地址）。
    # 注意：上游原文此处 `import subscriptions as _subs` 会把上文的子订阅计数
    # _subs 重绑定为模块，导致 "subscriptions" 字段无法序列化；fork 用独立别名。
    sub_url = str(body.get("url") or "").strip()
    if sub_url:
        import subscriptions as _subsmod
        _subsmod.register(sub_url, name=str(body.get("name") or ""),
                          refresh_days=body.get("refresh_days", 1))

    return {"code": 0, "msg": "", "data": {
        "scanned": len(raw_sites),
        "subscriptions": _subs,
        "t4": t4_report,
        "cms": {
            "candidates": len(cms_cands),
            "added": len(cms_added),
            "added_names": cms_added,
            "duplicate": cms_dup,
        },
        "drpy": drpy_report,
        "skipped": len(skipped),
        "skipped_detail": skipped[:60],
        "ad_rules_added": ad_rules_added,
        # 导入后自动清理掉的源（失效 / 风险源）
        "deleted": len(deleted),
        "deleted_detail": deleted[:60],
    }}


@admin_router.get("/v/api/ext/subscriptions")
async def ext_subscriptions_list():
    """已登记订阅列表（刷新周期/失败计数/最后错误）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs
    return {"code": 0, "msg": "", "data": _subs.list_subscriptions()}


@admin_router.post("/v/api/ext/subscriptions/refresh-days")
async def ext_subscriptions_refresh_days(request: Request):
    """设置某订阅的刷新周期（天；0=纯手动）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs
    body = await request.json()
    url = str(body.get("url") or "").strip()
    if not url:
        return JSONResponse({"code": 400, "msg": "缺少 url", "data": None},
                            status_code=400)
    return {"code": 0, "msg": "", "data": _subs.set_refresh_days(
        url, body.get("refresh_days", 0))}


@admin_router.post("/v/api/ext/subscriptions/refresh")
async def ext_subscriptions_refresh_now():
    """手动触发一次到期的订阅刷新（与后台调度共用同一导入路径；
    手动成功会清除失败暂停状态）。移植上游 beta.3（B8）。"""
    import subscriptions as _subs

    async def _refresh(url: str):
        class _Req:
            async def json(self):
                return {"url": url}
        resp = await ext_import_subscription(_Req())
        # fork 的 ext_import_subscription 成功返回 dict，失败返回 JSONResponse
        code = resp.get("code") if isinstance(resp, dict) else 502
        if code != 0:
            msg = resp.get("msg") if isinstance(resp, dict) else ""
            raise RuntimeError(msg or "订阅刷新失败")
    return {"code": 0, "msg": "", "data": await _subs.refresh_due(_refresh)}


@admin_router.get("/v/api/ext/adfilter/status")
async def ext_adfilter_status():
    """m3u8 去广告状态：总开关 + 动态检测 + 已合并的订阅规则组数/域名数。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    st = _adf.stats()
    st["dynamic"] = _adf._dynamic_enabled()
    st["sps"] = _adf.sps_enabled()
    # 附带各规则组的名称/域名，便于管理页展示
    st["groups"] = [{"name": g.get("name", ""),
                     "hosts": g.get("hosts", []),
                     "regex": len(g.get("regex", []))}
                    for g in _adf._load_rules()]
    return {"code": 0, "msg": "", "data": st}


@admin_router.post("/v/api/ext/adfilter/toggle")
async def ext_adfilter_toggle(request: Request):
    """开关 m3u8 去广告。body: {"enabled":bool} / {"dynamic":bool} / {"sps":bool}"""
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    body = await request.json()
    if "dynamic" in body:
        config.save({"ad_filter_dynamic": bool(body.get("dynamic"))})
    if "sps" in body:
        config.save({"ad_filter_sps": bool(body.get("sps"))})
        if not bool(body.get("sps")):
            _adf.reset_sps_cache()
    if "enabled" in body:
        _adf.set_enabled(bool(body.get("enabled")))
    return {"code": 0, "msg": "",
            "data": {"enabled": _adf.enabled(),
                     "dynamic": _adf._dynamic_enabled(),
                     "sps": _adf.sps_enabled()}}


@admin_router.post("/v/api/ext/adfilter/rules")
async def ext_adfilter_replace_rules(request: Request):
    """整体替换去广告规则（高级）。body: {"rules":[{name,hosts[],regex[]}]}"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import adfilter as _adf
    body = await request.json()
    n = _adf.replace_rules(body.get("rules") or [])
    return {"code": 0, "msg": "", "data": {"groups": n}}


# ---- 管理页响应优化：预压缩 + ETag/304 --------------------------------------
# 管理页是一份 ~172KB 的内联 HTML（编译期常量，不含任何令牌/会话数据）。
# 原先每打开一次都完整下载 172KB 且 Cache-Control: no-store 让浏览器永不缓存。
# 现改为：
#   1) 首次请求时用 gzip 压一次并缓存字节（172KB → ~49KB，-71%），
#      之后每请求直接返回缓存字节，无额外 CPU；
#   2) 用内容摘要做 ETag，Cache-Control 改成 no-cache（每次协商校验）：
#      内容没变就直接 304，浏览器不发响应体；
#   3) Vary: Accept-Encoding，避免压缩/未压缩版本被中间层串味。
_ADMIN_ETAG: str | None = None
_ADMIN_GZIP: bytes | None = None


def _admin_page_assets() -> tuple[str, bytes]:
    """返回 (ETag, gzip 字节)；两者按 ADMIN_HTML 内容算一次后缓存。"""
    global _ADMIN_ETAG, _ADMIN_GZIP
    from admin_ui import ADMIN_HTML
    if _ADMIN_ETAG is None:
        raw = ADMIN_HTML.encode("utf-8")
        _ADMIN_ETAG = '"' + hashlib.md5(raw).hexdigest() + '"'
        _ADMIN_GZIP = gzip.compress(raw, 9)
    return _ADMIN_ETAG, _ADMIN_GZIP or b""


@admin_router.get("/v/online-admin")
async def admin_page(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    from admin_ui import ADMIN_HTML
    etag, gz = _admin_page_assets()
    headers = {"Cache-Control": "no-cache", "ETag": etag,
               "Vary": "Accept-Encoding"}
    # 协商缓存：内容未变（同一构建）直接 304，不传响应体。
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)
    if "gzip" in request.headers.get("accept-encoding", "").lower():
        headers["Content-Encoding"] = "gzip"
        return Response(gz, media_type="text/html; charset=utf-8",
                        headers=headers)
    return Response(ADMIN_HTML, media_type="text/html; charset=utf-8",
                    headers=headers)



# >>> PRIVATE:CATVOD
# ---------------- 小雅网盘 HTTP 配置与 xlib 播放 ----------------
import catvod as _catvod

def _catvod_gate():
    return None
@admin_router.get("/v/api/ext/catvod/credentials",
                  dependencies=[Depends(_require_admin)])
async def catvod_credentials_get():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return JSONResponse({"code": 0, "msg": "",
                         "data": _catvod.private_status()})

@admin_router.post("/v/api/ext/catvod/credentials")
async def catvod_credentials_save(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    try:
        st = await asyncio.to_thread(
            _catvod.save_credentials,
            body.get("server"), body.get("username"), body.get("password"))
        return JSONResponse({"code": 0, "msg": "已保存并生效", "data": st})
    except Exception as exc:  # noqa: BLE001
        _log.debug("catvod_credentials_save failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200],
                             "data": None}, status_code=500)

@admin_router.get("/v/ext/xlib/play")
async def xlib_play(g: str, i: int = 0):
    """小雅分类库播放：用 AList /api/fs/get 取最终公网 CDN 直链，302 客户端直连。
    NAS 到该 CDN 不通，故服务端不代流，只做签名与跳转。"""
    from app import _xlib_on, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    gate_r = _catvod_gate()
    if gate_r:
        return gate_r
    if not _xlib_on():
        return JSONResponse({"code": 403, "msg": "小雅库未启用"}, status_code=403)
    import xlib as _xl
    found = _xl.library.by_guid(g)
    if not found:
        return JSONResponse({"code": 404, "msg": "影片不在索引"}, status_code=404)
    files = await _xl.library.show_files(found["show"])
    if not files:
        return JSONResponse({"code": 404, "msg": "无视频文件"}, status_code=404)
    i = max(0, min(i, len(files) - 1))
    try:
        url = await _xl.library.signed_raw(files[i])
    except Exception as exc:  # noqa: BLE001
        _log.debug("xlib_play failed", exc_info=True)
        return JSONResponse({"code": 502, "msg": str(exc)[:200]}, status_code=502)
    return RedirectResponse(url, status_code=302,
                            headers={"Cache-Control": "no-store"})
# <<< PRIVATE:CATVOD

# >>> PRIVATE:DRPY
# ---------------- drpyS JS 爬虫（Node sidecar，仅完整构建） ----------------
if features.DRPY:
    import drpy as _drpy

    def _drpy_src(sid: str):
        from app import config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        for s in config.all_sources():
            if s.get("drpy") and s.get("id") == sid:
                return s
        return None

    def _drpy_gate():
        if not _drpy.available():
            return JSONResponse(
                {"code": 503, "msg": "JS 爬虫运行时不可用（缺 Node/规则脚本）", "data": None},
                status_code=503)
        return None

    @admin_router.get("/v/api/ext/drpy/status")
    async def drpy_status():
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        sites = [{"id": s.get("id"), "name": s.get("name"),
                  "enabled": bool(s.get("enabled"))}
                 for s in config.all_sources() if s.get("drpy")]
        return JSONResponse({"code": 0, "msg": "", "data": {
            "available": _drpy.available(), "sites": sites}})

    @admin_router.get("/v/api/ext/drpy/home")
    async def drpy_home(sid: str):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            site = providers._drpy_site(src)
            home = await asyncio.to_thread(_drpy.home, site)
            return JSONResponse({"code": 0, "msg": "", "data": {
                "classes": catalogmod.filter_category_list(home.get("class", [])), "filters": home.get("filters", {})}})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_home failed: sid=%s", sid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @admin_router.get("/v/api/ext/drpy/category")
    async def drpy_category(sid: str, tid: str, pg: int = 1):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            res = await asyncio.to_thread(_drpy.category, providers._drpy_site(src), tid, pg)
            return JSONResponse({"code": 0, "msg": "", "data": res})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_category failed: sid=%s tid=%s", sid, tid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @admin_router.get("/v/api/ext/drpy/detail")
    async def drpy_detail(sid: str, vid: str):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            det = await asyncio.to_thread(_drpy.detail, providers._drpy_site(src), vid)
            eps = _drpy.parse_episodes(det)
            return JSONResponse({"code": 0, "msg": "",
                                 "data": {"vod": det, "episodes": eps}})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_detail failed: sid=%s vid=%s", sid, vid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @admin_router.get("/v/api/ext/drpy/play")
    async def drpy_play(sid: str, vid: str, flag: str = ""):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        g = _drpy_gate()
        if g:
            return g
        src = _drpy_src(sid)
        if not src:
            return JSONResponse({"code": 404, "msg": "未知 JS 源"}, status_code=404)
        try:
            res = await asyncio.to_thread(_drpy.play, providers._drpy_site(src), flag, vid)
            return JSONResponse({"code": 0, "msg": "", "data": res})
        except Exception as exc:  # noqa: BLE001
            _log.debug("drpy_play failed: sid=%s vid=%s", sid, vid, exc_info=True)
            return JSONResponse({"code": 500, "msg": str(exc)[:200], "data": None})

    @admin_router.get("/v/api/ext/drpy/remote")
    async def drpy_remote_list():
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        return JSONResponse({"code": 0, "msg": "",
                             "data": {"available": _drpy.available(),
                                      "sites": await asyncio.to_thread(_drpy.remote_status)}})

    @admin_router.post("/v/api/ext/drpy/remote-toggle")
    async def drpy_remote_toggle(request: Request):
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_toggle failed", exc_info=True)
            body = {}
        key, on = str(body.get("key", "")), bool(body.get("enabled"))
        ok = await asyncio.to_thread(_drpy.set_remote_enabled, key, on)
        if not ok:
            return JSONResponse(
                {"code": 409, "msg": "规则脚本未就绪，无法启用（可先重试下载）"},
                status_code=409)
        config.load()
        return JSONResponse({"code": 0, "msg": "", "data": {"key": key, "enabled": on}})

    @admin_router.post("/v/api/ext/drpy/remote-remove")
    async def drpy_remote_remove(request: Request):
        from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_remove failed", exc_info=True)
            body = {}
        key = str(body.get("key", ""))
        if not key or not await asyncio.to_thread(_drpy.remove_remote, key):
            return JSONResponse({"code": 404, "msg": "未知远程 JS 源"}, status_code=404)
        config.load()
        return JSONResponse({"code": 0, "msg": "", "data": {"key": key}})

    @admin_router.post("/v/api/ext/drpy/remote-retry")
    async def drpy_remote_retry(request: Request):
        from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
        try:
            body = await request.json()
        except Exception:
            _log.debug("drpy_remote_retry failed", exc_info=True)
            body = {}
        key = str(body.get("key", ""))
        res = await asyncio.to_thread(_drpy.retry_remote_script, key)
        if not res.get("ok"):
            return JSONResponse({"code": 502, "msg": res.get("error", "下载失败")},
                                status_code=502)
        return JSONResponse({"code": 0, "msg": "", "data": res})
# <<< PRIVATE:DRPY




# ---------------- 在线源健康画像（成功率/延迟，自动降权，通用能力） ----------------
@admin_router.get("/v/api/ext/source-health")
async def source_health():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    snap = sourcehealth.snapshot()
    # 按健康等级、成功率、延迟排序输出，便于管理页展示
    rows = sorted(
        snap.values(),
        key=lambda s: (s.get("grade", 1),
                       -s.get("success_rate", 0),
                       s.get("avg_latency", 99)))
    return JSONResponse({"code": 0, "data": {"sources": rows}})


@admin_router.post("/v/api/ext/source-health/reset")
async def source_health_reset(request: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    try:
        body = await request.json()
    except Exception:
        _log.debug("source_health_reset failed", exc_info=True)
        body = {}
    sourcehealth.reset((body or {}).get("key"))
    return JSONResponse({"code": 0})


# ---------------- 本片线路预测（linepredict）：海报预热→本片最快线→秒播 ----------------
# 上游 v0.2.68/69 移植。reset 只清预测缓存，不动竞速最快线记忆；
# 状态里的 chart_bindings 为 chartbind 持久化绑定计数。
@admin_router.get("/v/api/ext/linepredict")
async def linepredict_status():
    """返回当前已预测的本片最快线数与在途预热数（调试/管理页用）。"""
    from app import app, config, store  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return JSONResponse({"code": 0, "data": {
        "remembered": linepredict.count(),
        "inflight": linepredict.inflight_count(),
        "recent": [dict(r, title=(store.get_title_by_guid(r.get("og", "")) or {}
                                  ).get("title", r.get("og", "")[:12]))
                   for r in linepredict.snapshot(40)],
        "config": {
            "enabled": bool(config.read("linepredict_enabled",True)),
            "max_lines": int(config.read("linepredict_max_lines",2) or 2),
            "ttl_min": int(config.read("linepredict_ttl_min",30) or 30),
            "zero_race": bool(config.read("linepredict_zero_race",True)),
            "browse_probe": bool(config.read("browse_probe",True)),            "prewarm_mode": str(config.read("prewarm_mode","realtime")),
            "chart_bindings": chartbind.bind_store.status()}}})


@admin_router.post("/v/api/ext/linepredict/config")
async def linepredict_config(request: Request):
    from app import app, config  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await request.json()
    patch = {}
    if "enabled" in body:
        patch["linepredict_enabled"] = bool(body["enabled"])
    if "max_lines" in body:
        try:
            patch["linepredict_max_lines"] = min(3, max(1, int(body["max_lines"])))
        except (TypeError, ValueError):
            pass
    if "ttl_min" in body:
        # 管理页开关新增：预测缓存有效期（分钟），与已有 enabled/max_lines 同端点。
        try:
            patch["linepredict_ttl_min"] = min(120, max(5, int(body["ttl_min"])))
        except (TypeError, ValueError):
            pass
    if "zero_race" in body:
        # 零竞速直出开关：关时恢复旧行为（预测线只作竞速候选排序种子）。
        patch["linepredict_zero_race"] = bool(body["zero_race"])
    if "browse_probe" in body:
        patch["browse_probe"] = bool(body["browse_probe"])
    if patch:
        config.save(patch)
    return JSONResponse({"code": 0, "data": patch})


@admin_router.post("/v/api/ext/linepredict/reset")
async def linepredict_reset():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    linepredict.reset()
    return JSONResponse({"code": 0})


async def _json_body(request: Request) -> dict:
    try:
        return await request.json()
    except Exception:
        _log.debug("_json_body failed", exc_info=True)
        return {}



# ================= 网盘（夸克 / UC 等）登录/转存/直链 =================
try:
    import pan as _pan
except Exception:  # noqa: BLE001  # 公开构建已删除 pan.py
    _pan = None  # type: ignore
try:
    import panuc as _panuc
except Exception:  # noqa: BLE001  # 公开构建已删除 panuc.py
    _panuc = None  # type: ignore
try:
    import panali as _panali
except Exception:  # noqa: BLE001  # 公开构建已删除 panali.py
    _panali = None  # type: ignore

# provider key -> 实现模块（前端按 key 调 /pan/<key>/...，quark 走无前缀旧路径）
_PAN_MODS = {"quark": _pan, "uc": _panuc, "ali": _panali}

def _pan_ok(key: str = "quark"):
    return _PAN_MODS.get(key) is not None

def _pan_mod(key: str):
    from app import _PanUnsupported  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    m = _PAN_MODS.get(key or "quark")
    if m is None:
        raise _PanUnsupported("当前构建不含该网盘模块")
    return m

@admin_router.post("/v/api/ext/pan/cache/clear")
async def pan_cache_clear():
    """手动清理网盘播放缓存（立即执行，返回每家删除数与释放空间）。"""
    from app import _pan_cache_cleanup_once, app  # noqa: E402,F401 延迟导入
    try:
        res = await _pan_cache_cleanup_once(force=True)
    except Exception as exc:  # noqa: BLE001
        _log.debug("pan cache clear failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})
    total = sum(int((v or {}).get("deleted") or 0) for v in res.values())
    freed = sum(float((v or {}).get("freed") or 0) for v in res.values())
    return JSONResponse({"code": 0, "data": {"total": total,
                                            "freed": freed,
                                            "detail": res}})

@admin_router.get("/v/api/ext/pan/status")
async def pan_status():
    from app import _PAN_PROVIDERS, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    providers = [{"key": p["key"], "name": p["name"],
                  "playable": p["playable"]} for p in _PAN_PROVIDERS]
    logins = {}
    for key, mod in _PAN_MODS.items():
        if mod is not None:
            try:
                logins[key] = mod.account_info_safe()
            except Exception:  # noqa: BLE001
                _log.debug("pan_status failed", exc_info=True)
                pass
    supported = any(m is not None for m in _PAN_MODS.values())
    qk = logins.get("quark", {})
    return JSONResponse({"code": 0, "data": {
        "supported": supported, "providers": providers,
        "logins": logins, **qk}})

@admin_router.post("/v/api/ext/pan/detect")
async def pan_detect(body: dict | None = None):
    """识别一段文本（播放地址/线路名）里的网盘资源。供前端角标与提示使用。"""
    from app import _PAN_LINKSTART_RE, _pan_match, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    text = str((body or {}).get("text", ""))
    pv = _pan_match(text)
    linkstart = bool(_PAN_LINKSTART_RE.search(text))
    if not pv and not linkstart:
        return JSONResponse({"code": 0, "data": {"pan": False}})
    key = pv["key"] if pv else "quark"
    name = pv["name"] if pv else "网盘聚合(四盘)"
    playable = bool(pv and pv["playable"])
    mod = _PAN_MODS.get(key)
    logged = bool(playable and mod is not None and mod.logged_in())
    return JSONResponse({"code": 0, "data": {
        "pan": True, "key": key, "name": name,
        "playable": playable, "linkstart": linkstart,
        "logged_in": logged}})

async def _pan_qr_start(key: str):
    mod = _pan_mod(key)
    try:
        s = await asyncio.to_thread(mod.qr_start)
        try:
            s["qr_png"] = "data:image/png;base64," + (
                await asyncio.to_thread(
                    lambda: __import__("base64").b64encode(
                        mod.qr_png(s["qr_text"])).decode()))
        except Exception:  # noqa: BLE001
            _log.debug("_pan_qr_start failed", exc_info=True)
            pass
        return JSONResponse({"code": 0, "data": s})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_qr_start failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@admin_router.post("/v/api/ext/pan/qr/start")
async def pan_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("quark")

@admin_router.post("/v/api/ext/pan/uc/qr/start")
async def pan_uc_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("uc")

@admin_router.post("/v/api/ext/pan/ali/qr/start")
async def pan_ali_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("ali")

@admin_router.post("/v/api/ext/pan/ali/cred")
async def pan_ali_cred(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await req.json()
    try:
        _panali.set_credentials(body.get("client_id", ""),
                                body.get("client_secret", ""))
        return JSONResponse({"code": 0})
    except Exception as exc:
        _log.debug("pan_ali_cred failed", exc_info=True)
        return JSONResponse({"code": 400, "msg": str(exc)[:200]})

_PAN_PAGE_HTML = """<!doctype html><html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>网盘 · 登录</title>
<style>
body{margin:0;background:#0f1115;color:#e6e6e6;font-family:system-ui,-apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:480px;margin:0 auto;padding:24px 18px 48px}
h1{font-size:20px;margin:8px 0 4px}.sub{color:#8b93a7;font-size:13px;margin-bottom:16px}
.card{background:#171a21;border:1px solid #232733;border-radius:14px;padding:18px;margin-bottom:16px}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
button{background:#3b82f6;color:#fff;border:0;border-radius:10px;padding:10px 16px;font-size:14px;cursor:pointer}
button.ghost{background:#262b36}
button:disabled{opacity:.5;cursor:not-allowed}
#qr{width:240px;height:240px;background:#fff;border-radius:12px;display:block;margin:6px auto;image-rendering:pixelated}
.muted{color:#8b93a7;font-size:12px}
.st{font-size:14px;padding:10px 12px;border-radius:10px;background:#10131a;border:1px solid #232733}
.st.ok{color:#4ade80}.st.bad{color:#f87171}.st.wait{color:#fbbf24}
textarea{width:100%;box-sizing:border-box;background:#10131a;color:#e6e6e6;border:1px solid #2a2f3c;border-radius:10px;padding:10px;font-size:12px;height:84px;resize:vertical}
input{flex:1;min-width:0;background:#10131a;color:#e6e6e6;border:1px solid #2a2f3c;border-radius:10px;padding:10px;font-size:13px}
a{color:#60a5fa}
.log{font-size:12px;color:#9aa3b8;white-space:pre-wrap;margin-top:8px;min-height:16px}
.tag{display:inline-block;background:#222b3a;color:#7db1ff;border-radius:6px;padding:1px 7px;font-size:11px;margin-left:6px}
.tabs{display:flex;gap:8px;margin-bottom:16px}
.tab{flex:1;text-align:center;padding:11px 0;border-radius:10px;background:#171a21;border:1px solid #232733;color:#9aa3b8;cursor:pointer;font-size:14px}
.tab.on{background:#3b82f6;color:#fff;border-color:#3b82f6}
.file{display:flex;justify-content:space-between;gap:8px;padding:8px 2px;border-bottom:1px solid #232733;font-size:13px}
.file button{padding:5px 10px;font-size:12px;white-space:nowrap}
.size{color:#8b93a7;font-size:11px;white-space:nowrap}
</style></head><body><div class="wrap">
<h1>网盘播放 <span class="tag">夸克 / UC / 阿里</span></h1>
<div class="sub">登录网盘后，资源站里的网盘分享链接会自动转存并原画播放（不占用安卓运行时）。凭据仅保存在本机 NAS。</div>

<div class="tabs">
  <div class="tab on" id="tab-quark" onclick="switchTab('quark')">夸克网盘</div>
  <div class="tab" id="tab-uc" onclick="switchTab('uc')">UC网盘</div>
  <div class="tab" id="tab-ali" onclick="switchTab('ali')">阿里云盘</div>
</div>

<div class="card" id="aliCredCard" style="display:none">
  <strong>阿里云盘 · 开放平台凭据（扫码前先填一次）</strong>
  <div class="muted" style="line-height:1.8;margin:8px 0">
阿里云盘网页接口有设备签名，本插件走官方开放平台，更稳定：<br>
1. 打开 <a href="https://open.alipan.com" target="_blank">open.alipan.com</a>，用你的阿里云盘账号登录 → 创建一个应用（类型选“网页应用”，回调地址填 <span class="tag">https://127.0.0.1</span> 即可，无需真正部署）；<br>
2. 复制应用的 <b>Client ID</b> 与 <b>Client Secret</b> 填入下方保存；<br>
3. 再点下方“生成二维码”，用阿里云盘 App 扫码授权（refresh_token 长效，会自动续期）。
也可不建应用，直接在“粘贴凭据”里贴入已有的 refresh_token。
  </div>
  <input id="aliCid" placeholder="Client ID" style="margin-bottom:8px">
  <input id="aliCsec" placeholder="Client Secret">
  <div style="height:8px"></div>
  <div class="row"><button onclick="saveAliCred()">保存凭据</button></div>
  <div class="log" id="credLog"></div>
</div>

<div class="card"><div class="st" id="st">读取登录状态…</div></div>

<div class="card">
  <strong>方式一 · 扫码登录</strong>
  <div class="row" style="justify-content:space-between;margin-top:8px">
<span class="muted" id="qrHint">用对应网盘 App 扫码</span>
<button id="btnQr" onclick="startQr()">生成二维码</button>
  </div>
  <img id="qr" alt="二维码" style="display:none">
  <div class="log" id="qrLog"></div>
  <div class="muted" style="margin-top:8px" id="qrTip">夸克：用夸克网盘 App 内「扫一扫」；若打开下载页请改用 Cookie。</div>
</div>

<div class="card">
  <strong>方式二 · 粘贴 Cookie</strong>
  <div style="height:8px"></div>
  <textarea id="ck" placeholder="登录网盘网页版后，F12 → Network → 复制任一请求的 Cookie 整行（需含 __pus / __puus）"></textarea>
  <div style="height:8px"></div>
  <div class="row"><button onclick="saveCk()">保存 Cookie</button><button class="ghost" onclick="doLogout()">退出登录</button></div>
  <div class="log" id="ckLog"></div>
</div>

<div class="card">
  <strong>测试 · 解析一个分享</strong>
  <div style="height:8px"></div>
  <input id="surl" placeholder="粘贴当前网盘的分享链接，提取码可附 ?pwd=xxxx">
  <div style="height:8px"></div>
  <div class="row"><button class="ghost" onclick="doResolve()">解析并转存</button></div>
  <div class="log" id="rsLog"></div>
</div>

<div class="card">
  <div class="row" style="justify-content:space-between">
<strong>我的转存</strong><button class="ghost" onclick="loadList()">刷新</button>
  </div>
  <div class="muted" style="margin:6px 0">显示当前网盘的 <b>fnmedia转存</b> 目录；影片点开可直接在本页播放。</div>
  <div id="myList" class="muted">登录后点刷新。</div>
</div>

<div class="card">
  <strong>支持的网盘</strong>
  <div style="height:8px"></div>
  <div id="pvList" class="muted">读取中…</div>
</div>

<div class="card">
  <strong>怎么知道某个资源是网盘资源？</strong>
  <div class="muted" style="line-height:1.9;margin-top:8px">
网盘资源的播放地址是<b>某家网盘的分享链接</b>。识别特征：<br>
① 线路/站点名带「<b>四盘 / 优夸 / 夸父 / 盘搜 / 聚盘搜 / 云盘</b>」等字样；<br>
② 播放地址形如 <span class="tag">pan.quark.cn/s/…</span><span class="tag">drive.uc.cn/s/…</span><span class="tag">alipan.com/s/…</span><span class="tag">pan.baidu.com/s/…</span>；<br>
③ 部分聚合源先给中转 <span class="tag">…/link_start/?redirect_to=pan_id_…</span> 再 302 跳转；<br>
本插件<b>自动识别</b>：已登录且支持的网盘直接转存原画；暂不支持的网盘会明确提示，可改选夸克 / UC 线路。
  </div>
</div>
</div>
<script>
const $=id=>document.getElementById(id);
let cur='quark', STATUS=null, pollTimer=null;
const META={
  quark:{name:'夸克网盘', qr:'请用夸克网盘 App 扫码确认…',
     tip:'夸克：用夸克网盘 App 内「扫一扫」；若打开下载页请改用 Cookie。',
     ph:'https://pan.quark.cn/s/xxxx  提取码可附 ?pwd=xxxx'},
  uc:{name:'UC网盘', qr:'请用手机 UC 浏览器 / UC网盘 App 扫码确认…',
  tip:'UC：用手机 UC 浏览器的「扫一扫」或 UC网盘 App 扫码；不行请改用 Cookie。',
  ph:'https://drive.uc.cn/s/xxxx  提取码可附 ?pwd=xxxx'},
  ali:{name:'阿里云盘', qr:'请用阿里云盘 App 扫码授权…',
   tip:'阿里云盘走官方开放平台：先在上方填 Client ID/Secret 保存，再生成二维码扫码；也可直接粘贴 refresh_token。',
   ph:'https://www.alipan.com/s/xxxx  提取码可附 ?pwd=xxxx'}
};
const base=p=>'/v/api/ext/pan/'+(p==='quark'?'':p+'/');
function show(el,cls,msg){el.className='st '+cls;el.textContent=msg;}
function log(id,msg){$(id).textContent=msg;}
async function api(p,body){
  const r=await fetch(p,{method:'POST',headers:{'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined});
  return r.json();
}
function info(){return (STATUS.logins&&STATUS.logins[cur])||{};}
async function refresh(){
  STATUS=await (await fetch('/v/api/ext/pan/status')).json().then(j=>j.data||{});
  const d=info();
  const el=$('st');
  if(d.logged_in){
let extra='';
if(d.saved_ts){
  const ageH=(Date.now()/1000-d.saved_ts)/3600;
  if(cur==='ali') extra=' · 授权长效，自动续期';
  else if(ageH>=2.5) extra=' · <span style="color:#fbbf24">播放票据约3小时过期，若播放失败请重新扫码</span>';
  else extra=' · 已登录 '+ageH.toFixed(1)+' 小时';
}
show(el,'ok','当前：'+META[cur].name+' · 已登录：'+(d.nickname||'用户')+extra);
  }
  else if(STATUS.supported) show(el,'bad','当前：'+META[cur].name+' · 未登录');
  else show(el,'bad','当前构建不含网盘模块');
  $('qrHint').textContent=META[cur].name+' · 扫码';
  $('qrTip').textContent=META[cur].tip;
  $('surl').placeholder=META[cur].ph;
  $('aliCredCard').style.display=(cur==='ali')?'block':'none';
  $('ck').placeholder=(cur==='ali')
?'可直接粘贴阿里云盘的 refresh_token（alist 等工具可导出）；夸克/UC 才粘贴 Cookie'
:'登录网盘网页版后，F12 → Network → 复制任一请求的 Cookie 整行（需含 __pus / __puus）';
  const pv=$('pvList');
  if(Array.isArray(STATUS.providers)){
pv.innerHTML=STATUS.providers.map(p=>{
  const lg=STATUS.logins&&STATUS.logins[p.key]&&STATUS.logins[p.key].logged_in;
  const badge=lg?'<span style="color:#4ade80">已登录</span>'
    :p.playable?'<span style="color:#7db1ff">可登录</span>'
    :'<span style="color:#8b93a7">适配中</span>';
  return '<div style="display:inline-block;min-width:150px;margin:3px 10px 3px 0">'+p.name+'：'+badge+'</div>';
}).join('');
if(d.logged_in) loadList();
  }
}
function switchTab(p){
  cur=p;clearInterval(pollTimer);
  $('tab-quark').classList.toggle('on',p==='quark');
  $('tab-uc').classList.toggle('on',p==='uc');
  $('tab-ali').classList.toggle('on',p==='ali');
  $('qr').style.display='none';$('qr').removeAttribute('src');
  $('btnQr').disabled=false;
  ['qrLog','ckLog','rsLog'].forEach(i=>$(i).textContent='');
  refresh();
}
async function saveAliCred(){
  const client_id=$('aliCid').value.trim(),client_secret=$('aliCsec').value.trim();
  if(!client_id||!client_secret){log('credLog','请填写 Client ID 与 Client Secret');return;}
  log('credLog','保存中…');
  const j=await api('/v/api/ext/pan/ali/cred',{client_id,client_secret});
  log('credLog',j.code===0?'凭据已保存，可以生成二维码扫码授权了。':('失败：'+(j.msg||'')));
}
async function startQr(){
  $('btnQr').disabled=true;log('qrLog','正在生成…');
  const j=await api(base(cur)+'qr/start',{});
  if(j.code!==0){log('qrLog','生成失败：'+(j.msg||''));$('btnQr').disabled=false;return;}
  const d=j.data;$('qr').src=d.qr_png;$('qr').style.display='block';
  log('qrLog',META[cur].qr);
  clearInterval(pollTimer);
  pollTimer=setInterval(async()=>{
const p=await api(base(cur)+'qr/poll',d);
const pd=p.data||{};
if(pd.status==='success'){clearInterval(pollTimer);log('qrLog','登录成功 ✓ '+(pd.nickname||''));$('qr').style.display='none';$('btnQr').disabled=false;refresh();}
else if(pd.status==='expired'){clearInterval(pollTimer);log('qrLog','二维码已过期，请重新生成');$('btnQr').disabled=false;}
else if(pd.status==='scanned'){log('qrLog','已扫码，请在手机上确认…');}
  },2500);
}
async function saveCk(){
  const cookie=$('ck').value.trim();if(!cookie){log('ckLog','请粘贴 Cookie');return;}
  log('ckLog','校验中…');
  const j=await api(base(cur)+'cookie',{cookie});
  log('ckLog',j.code===0?('保存成功：'+((j.data||{}).nickname||'')):('失败：'+(j.msg||'')));
  if(j.code===0){$('ck').value='';refresh();}
}
async function doResolve(){
  const url=$('surl').value.trim();if(!url){log('rsLog','请填分享链接');return;}
  log('rsLog','解析+转存+取直链中（大文件可能较慢）…');
  const j=await api(base(cur)+'resolve',{url});
  if(j.code!==0){log('rsLog','失败：'+(j.msg||''));return;}
  const d=j.data;let s='标题：'+d.title+'\\n可播 '+d.items.filter(x=>x.url).length+' / '+d.items.length+' 集\\n';
  d.items.slice(0,12).forEach(x=>{s+='\\n'+(x.url?'▶ ':'⊘ ')+x.name+'  '+(x.size/1048576).toFixed(0)+'MB';});
  log('rsLog',s);
}
function fmtSize(n){if(!n)return'';if(n>1073741824)return(n/1073741824).toFixed(2)+'GB';if(n>1048576)return(n/1048576).toFixed(0)+'MB';return(n/1024).toFixed(0)+'KB';}
async function loadList(){
  const box=$('myList');box.textContent='读取中…';
  const r=await fetch(base(cur)+'list');const j=await r.json();
  if(j.code!==0){box.textContent=j.msg||'读取失败';return;}
  const items=(j.data&&j.data.items)||[];
  if(!items.length){box.textContent='转存目录暂无文件。播放资源站网盘链接后，文件会自动转存到这里。';return;}
  box.innerHTML=items.map(x=>{
const right=x.play?`<button onclick="playMine('${x.play}','${encodeURIComponent(x.name)}')">播放</button>`
  :(x.dir?'📁':'');
return `<div class="file"><span title="${x.name.replace(/"/g,'')}">${x.dir?'📁 ':'🎬 '}${x.name}</span><span style="display:flex;gap:8px;align-items:center"><span class="size">${fmtSize(x.size)}</span>${right}</span></div>`;
  }).join('');
}
function playMine(path,name){
  const url=path+(path.includes('?')?'&':'?')+'inline=1';
  let w=window.open('','_blank');
  if(w){w.document.write('<title>'+decodeURIComponent(name)+'</title><video src="'+url+'" controls autoplay style="width:100%;height:100%;background:#000"></video>');}
  else location.href=url;
}
async function doLogout(){if(!confirm('确认退出 '+META[cur].name+' 登录？'))return;await api(base(cur)+'logout',{});refresh();}
refresh();
</script></body></html>"""

@admin_router.get("/v/api/ext/pan/page")
async def pan_page():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return HTMLResponse(_PAN_PAGE_HTML)

async def _pan_poll(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(mod.qr_poll, body)
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_poll failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@admin_router.post("/v/api/ext/pan/qr/poll")
async def pan_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("quark", req)

@admin_router.post("/v/api/ext/pan/uc/qr/poll")
async def pan_uc_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("uc", req)

@admin_router.post("/v/api/ext/pan/ali/qr/poll")
async def pan_ali_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("ali", req)

async def _pan_cookie(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(mod.set_cookie, body.get("cookie", ""))
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_cookie failed", exc_info=True)
        return JSONResponse({"code": 400, "msg": str(exc)[:200]})

@admin_router.post("/v/api/ext/pan/cookie")
async def pan_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("quark", req)

@admin_router.post("/v/api/ext/pan/uc/cookie")
async def pan_uc_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("uc", req)

@admin_router.post("/v/api/ext/pan/ali/cookie")
async def pan_ali_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("ali", req)


async def _pan_resolve(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(
            mod.resolve_share, body.get("url", ""),
            body.get("passcode", ""))
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_resolve failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@admin_router.post("/v/api/ext/pan/resolve")
async def pan_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("quark", req)

@admin_router.post("/v/api/ext/pan/uc/resolve")
async def pan_uc_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("uc", req)

@admin_router.post("/v/api/ext/pan/ali/resolve")
async def pan_ali_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("ali", req)

@admin_router.post("/v/api/ext/pansou/share")
async def pansou_share(req: Request):
    """PanSou 手动线：贴一条网盘分享链接（搜索未接通时的可用核心）。

    Body {"mg","url","index"?}；url 须是夸克/UC/阿里可转存分享链接。
    登记后立即 kick：已登录则后台转存，成功即 ready；未登录则置
    need_login，播放画面扫码后自动继续。不新增鉴权（与 /v/api/ext/pan/*
    一致，本批不接 admin_auth）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import pansou as _pansou
    try:
        body = await req.json()
    except Exception:
        _log.debug("pansou_share bad body", exc_info=True)
        body = {}
    mg = str((body or {}).get("mg") or "").strip()
    url = str((body or {}).get("url") or "").strip()
    if not mg or not url:
        return JSONResponse({"code": 400, "msg": "缺少 mg 或 url"})
    try:
        idx = int((body or {}).get("index") or 0)
    except (TypeError, ValueError):
        idx = 0
    try:
        st = _pansou._pansou_set_manual_share(mg, url, idx)
    except ValueError as exc:
        return JSONResponse({"code": 400, "msg": str(exc)})
    _pansou._pansou_manual_kick(mg)
    return JSONResponse({"code": 0, "data": st})

@admin_router.get("/v/api/ext/pansou/status")
async def pansou_status(req: Request):
    """PanSou 手动线状态查询：?mg=…，返回 state/title/provider/error 等。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import pansou as _pansou
    mg = (req.query_params.get("mg") or "").strip()
    return JSONResponse({"code": 0, "data": _pansou._pansou_status(mg)})

async def _pan_list(key: str, req: Request):
    mod = _pan_mod(key)
    fid = (req.query_params.get("fid") or "").strip()
    try:
        r = await asyncio.to_thread(mod.list_dir, fid)
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_list failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@admin_router.get("/v/api/ext/pan/list")
async def pan_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("quark", req)

@admin_router.get("/v/api/ext/pan/uc/list")
async def pan_uc_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("uc", req)

@admin_router.get("/v/api/ext/pan/ali/list")
async def pan_ali_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("ali", req)

async def _pan_logout(key: str):
    mod = _PAN_MODS.get(key)
    if mod is not None:
        await asyncio.to_thread(mod.logout)
    return JSONResponse({"code": 0})

@admin_router.post("/v/api/ext/pan/logout")
async def pan_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("quark")

@admin_router.post("/v/api/ext/pan/uc/logout")
async def pan_uc_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("uc")

@admin_router.post("/v/api/ext/pan/ali/logout")
async def pan_ali_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("ali")

# provider -> 播放代理注入的 Referer / 模块
_PAN_PLAY_REF = {"quark": "https://pan.quark.cn/", "uc": "https://drive.uc.cn/", "ali": "https://www.alipan.com/"}

def _pan_m3u8_absolutize(text: str, base_url: str) -> str:
    """把 HLS 清单的相对分片/密钥 URI 相对地址绝对化为真实网盘 CDN 地址。

    只做相对→绝对，不改写到本机；后续由通用 HLS 管道统一包 /seg 代理。"""
    def _abs(m):
        return m.group(1) + '"' + urllib.parse.urljoin(base_url, m.group(2)) + '"'
    out = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith("#"):
            if 'uri="' in s.lower():
                line = re.sub(r'(URI=)"([^"]+)"', _abs, line, flags=re.I)
            out.append(line)
        else:
            out.append(urllib.parse.urljoin(base_url, s))
    return "\n".join(out) + "\n"

async def _pan_stream(key: str, request: Request):
    mod = _pan_mod(key)
    fid = request.query_params.get("fid", "")
    if not fid:
        return JSONResponse({"code": 400, "msg": "缺少 fid"}, status_code=400)
    try:
        meta = await asyncio.to_thread(mod.playable, fid)
        url = meta["url"]
        cookie = await asyncio.to_thread(mod.auth_cookie_or_raise)
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_stream failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]},
                            status_code=500)
    is_m3u8 = meta.get("m3u8") or ".m3u8" in url.split("?", 1)[0].lower()
    # 转码档（mkv 等不直出的源）夸克给的是 HLS 清单，且分片是【相对路径】。
    # 飞牛经 main.m3u8 通用管道播放时会以本端点地址作 base 再 urljoin，会拼错；
    # 故这里把清单内分片/密钥相对 URI 绝对化为【真实夸克 CDN 地址】（不指向
    # 本机）。通用管道随后会再统一包进 /seg 代理并在那里注入网盘 Cookie
    #（裸取夸克分片会 412）。
    if is_m3u8 and request.method == "GET":
        try:
            async with httpx.AsyncClient(trust_env=False,
                                        timeout=40) as pc:
                pr = await pc.get(url, headers={"Cookie": cookie})
            if pr.status_code == 200 and "#EXTM3U" in pr.text[:64]:
                body = _pan_m3u8_absolutize(pr.text, url)
                return Response(
                    body, media_type="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store",
                             "Access-Control-Allow-Origin": "*"})
        except Exception:  # noqa: BLE001
            _log.info("pan m3u8 absolutize failed, passthrough",
                      exc_info=True)
    fwd = {"Cookie": cookie, "Referer": _PAN_PLAY_REF.get(key, "")}
    rng = request.headers.get("range")
    if rng:
        fwd["Range"] = rng
    client = httpx.AsyncClient(trust_env=False, timeout=60,
                               follow_redirects=True)
    try:
        upstream = await client.send(
            client.build_request(request.method, url, headers=fwd),
            stream=True)
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_stream failed", exc_info=True)
        await client.aclose()
        return JSONResponse({"code": 502, "msg": str(exc)[:200]},
                            status_code=502)
    passthrough = ["content-type", "content-length", "content-range",
                   "accept-ranges", "last-modified", "etag"]
    headers = {k: v for k, v in upstream.headers.items()
               if k.lower() in passthrough}

    async def _gen():
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(
        _gen(), status_code=upstream.status_code, headers=headers)



@admin_router.api_route("/v/api/ext/pan/play", methods=["GET", "HEAD"])
async def pan_play(request: Request):
    """夸克原画 CDN：注入 Cookie 流式代理，透传 Range 支持拖动(206)。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("quark", request)

@admin_router.api_route("/v/api/ext/pan/uc/play", methods=["GET", "HEAD"])
async def pan_uc_play(request: Request):
    """UC 网盘原画 CDN：同上。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("uc", request)

@admin_router.api_route("/v/api/ext/pan/ali/play", methods=["GET", "HEAD"])
async def pan_ali_play(request: Request):
    """阿里云盘：开放平台转码 m3u8 或原画下载直链（直链自带签名，无需鉴权头）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("ali", request)
