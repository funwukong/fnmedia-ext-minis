# -*- coding: utf-8 -*-
"""飞牛影视账号识别（只读官方库）。

飞牛影视每个请求都带登录 token（``Authorization`` 头或 ``Trim-MC-token``
cookie）。官方媒体服务用它在
``trimactivity.db.user_token`` 里映射到 ``user_guid``，用户名/管理员标记在
``trimmedia.db.user``。我们**只读**这两个 SQLite 库（``mode=ro``，不写不锁），
并在内存里缓存映射，从而在不改 App、不重放签名的前提下知道“现在是哪个账号在看”。

任何一步失败（库路径变化/无权限/库被 WAL 占用）都安全降级为“未知账号”，
由调用方按默认开关处理（fail-open：未知账号默认可见、可在线搜索）。
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("fnusers")

# 官方媒体服务数据目录（trim-media 以 --root 指向；多卷兜底）
_DB_CANDIDATES = [
    "/usr/local/apps/@appdata/trim.media/database",
    "/vol2/@appdata/trim.media/database",
    "/vol1/@appdata/trim.media/database",
]


def _db_dir() -> str | None:
    for d in _DB_CANDIDATES:
        if os.path.isfile(os.path.join(d, "trimmedia.db")):
            return d
    return None


_lock = threading.Lock()
_cache: dict[str, tuple[float, dict | None]] = {}
_TTL = 30.0   # token→用户 缓存秒数（登录会话较长，30s 足够省 DB 压力）
_NEG_TTL = 10.0


def _ro_connect(path: str) -> sqlite3.Connection:
    uri = f"file:{path}?mode=ro&immutable=0"
    conn = sqlite3.connect(uri, uri=True, timeout=2.0,
                           isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def token_from_request(request) -> str:
    """从 Starlette 请求里取登录 token。"""
    try:
        tok = request.headers.get("authorization") or \
            request.headers.get("trim-mc-token")
        if tok:
            return tok.strip()
        ck = request.headers.get("cookie") or ""
        for part in ck.split(";"):
            if "=" in part:
                k, v = part.strip().split("=", 1)
                if k.strip().lower() == "trim-mc-token":
                    return v.strip()
    except Exception:
        _log.debug("token_from_request failed", exc_info=True)
        return ""
    return ""


def _lookup(token: str) -> dict | None:
    d = _db_dir()
    if not d or not token:
        return None
    try:
        act = os.path.join(d, "trimactivity.db")
        med = os.path.join(d, "trimmedia.db")
        with _ro_connect(act) as c:
            row = c.execute(
                "SELECT user_guid FROM user_token WHERE token=? AND status=1 "
                "ORDER BY update_time DESC LIMIT 1", (token,)).fetchone()
        if not row:
            return None
        ug = row["user_guid"]
        with _ro_connect(med) as c:
            u = c.execute(
                "SELECT guid,username,is_admin FROM user WHERE guid=?",
                (ug,)).fetchone()
        if not u:
            return {"guid": ug, "name": "", "is_admin": False}
        return {"guid": u["guid"], "name": u["username"] or "",
                "is_admin": bool(u["is_admin"])}
    except Exception:
        _log.debug("_lookup failed", exc_info=True)
        return None


def _cache_key(token: str) -> str:
    """缓存键 = token 的 SHA-256（P1-A11）：明文 token 不再作字典键
    长期驻留内存；查库仍用原文 token，键只用于缓存索引。"""
    import hashlib
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _result(u: dict | None) -> dict:
    # 返回字典不再带 token 字段（P1-A11）：调用方已有原文 token，
    # 不必经 resolve 回传一份，免得 token 在调用链里多处驻留。
    if not u:
        return {"known": False, "guid": "", "name": "", "is_admin": False}
    return {"known": True, "guid": u["guid"], "name": u["name"],
            "is_admin": u["is_admin"]}


def _prune_expired(now: float) -> None:
    """清理过期缓存条目（P1-A11）：原先过期条目只在超 2000 条时才
    淘汰最旧一半，长期挂机下过期 token 仍驻留内存。每次 resolve
    写缓存时顺带清理已过期条目（TTL 30s/10s，扫描成本可忽略）。"""
    expired = [k for k, (ts, u) in _cache.items()
               if now - ts >= (_TTL if u else _NEG_TTL)]
    for k in expired:
        _cache.pop(k, None)


def resolve(request) -> dict:
    """返回当前账号：{known, guid, name, is_admin}。

    known=False 表示识别不了（本地/异常），调用方按默认策略处理。

    P1-21：锁外查库、锁内只换缓存。原先 ``with _lock`` 内调
    ``_lookup``（3 次 isfile + 两次 SQLite 查询），未命中时并发请求
    串行等 DB。现为双重检查：
    1) 锁外先查缓存（dict.get 是原子的），命中直接走快路径；
    2) 未命中时锁外查库（SQLite I/O 不持锁，并发请求不再互相堵）；
    3) 再加锁写入缓存，写前再查一次——并发请求可能已写入更新鲜的
       条目，别用本次查到的旧结果覆盖它。
    TTL 语义不变：正缓存 30s、负缓存 10s；查库失败仍返回未知身份，
    由调用方按 fail-closed 处理。
    """
    token = token_from_request(request)
    if not token:
        return {"known": False, "guid": "", "name": "", "is_admin": False}
    now = time.time()
    key = _cache_key(token)
    hit = _cache.get(key)
    if hit and now - hit[0] < (TTL_VALID if hit[1] else _NEG_TTL):
        return _result(hit[1])
    u = _lookup(token)
    write_now = time.time()
    with _lock:
        cur = _cache.get(key)
        if cur and write_now - cur[0] < (TTL_VALID if cur[1] else _NEG_TTL):
            # 并发请求已写入更新鲜的缓存：用它，别覆盖
            u = cur[1]
        else:
            _cache[key] = (write_now, u)
            _prune_expired(write_now)
            if len(_cache) > 2000:
                # 简单淘汰最旧的一半
                for k in sorted(_cache, key=lambda x: _cache[x][0])[:1000]:
                    _cache.pop(k, None)
    return _result(u)


TTL_VALID = _TTL


def identity_health() -> dict:
    """身份识别健康状态（P1-A5）：供管理页/status 显性告警。
    DB 路径变更或权限问题时身份识别失败，虚拟库按 fail-open 默认
    全部可见——静默放开。返回 db_ok（能否读到官方用户库）与
    known_users（已识别账号数），调用方据此告警。"""
    d = _db_dir()
    if not d:
        return {"db_ok": False, "known_users": 0,
                "reason": "未找到官方用户库（trimmedia.db），身份识别不可用"}
    # list_users() 内部已兜底（失败返回 []），这里不再重复 try/except。
    users = list_users()
    return {"db_ok": True, "known_users": len(users), "reason": ""}


def list_users() -> list[dict]:
    """列出官方媒体库账号，供管理页授权（只读）。"""
    d = _db_dir()
    if not d:
        return []
    try:
        with _ro_connect(os.path.join(d, "trimmedia.db")) as c:
            rows = c.execute(
                "SELECT guid,username,is_admin,status FROM user "
                "WHERE guid<>'default-user-template' ORDER BY is_admin DESC, username"
            ).fetchall()
        return [{"guid": r["guid"], "name": r["username"] or r["guid"][:8],
                 "is_admin": bool(r["is_admin"]), "status": r["status"]} for r in rows]
    except Exception:
        _log.debug("list_users failed", exc_info=True)
        return []
