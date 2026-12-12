#!/usr/bin/env python3
"""实时播放诊断（内存态，不落盘）。

用途：管理台「实时播放诊断」展示此刻有哪些端（TV/Android/iOS/Web）在访问/播放、
走的是本地构造还是透传官方、哪一步出错。用于在用户报“某端不能播”时第一时间定位。

设计原则：
  * 纯内存、有界环形缓冲，进程重启即清空，绝不持久化、不记录完整 UA 之外的隐私。
  * 只记录播放链路相关接口（库浏览/详情/选集/播放/分片），过滤高频管理类噪声。
  * 按“设备”聚合：同类端 + 来源 IP + UA 指纹归为同一设备，展示该设备最近请求与
    当前播放会话。
"""
from __future__ import annotations

import re
import time
from collections import OrderedDict, deque
from threading import Lock

import client as clientmod

# 每设备保留的最近请求条数 / 设备上限 / 会话空闲过期（秒）
MAX_EVENTS_PER_DEVICE = 60
MAX_DEVICES = 32
SESSION_TTL = 600

# 验收会话期间每设备额外保留的「按 stage 保底」事件数：分片（seg）一次
# 起播就是几十条，60 条环形缓冲很快被刷穿，把 play/info、play/play、
# 搜索、详情这些关键阶段事件冲掉（真机 2026-11-26 验收报告实测）。
_ACCEPTANCE_PER_STAGE_KEEP = 6
_ACCEPTANCE_STAGES = ("library", "search", "detail", "play", "media",
                      "hls", "seg", "direct", "live")
# 错误滚动窗口：最近 5 分钟内的错误数（ERROR_WINDOW 秒）+ 时间戳队列上限
ERROR_WINDOW = 300
ERR_TS_MAXLEN = 64

_LOCK = Lock()
_DEVICES: "OrderedDict[str, dict]" = OrderedDict()
_SEQ = 0

# ---- 播放验收会话（内存标记）：管理页「开始播放验收」后，后续事件打上
# 同一 tag，报告接口只取该会话内的事件，实现首页/搜索/详情/起播/拖动/
# 续播的一次性隔离验收。不落盘、重启即清。
_SESSION_TAG = ""


def start_acceptance_session(tag: str = "") -> str:
    """开启一次播放验收会话，返回本次会话 tag。"""
    global _SESSION_TAG
    _SESSION_TAG = (tag or f"acceptance-{int(time.time())}")[:80]
    return _SESSION_TAG


def acceptance_session() -> str:
    """当前验收会话 tag；未开启时为空串。"""
    return _SESSION_TAG


def clear_acceptance_session() -> None:
    """结束并清空验收会话标记与按 stage 保底队列。"""
    global _SESSION_TAG
    _SESSION_TAG = ""
    with _LOCK:
        for dev in _DEVICES.values():
            dev.pop("_acc_keep", None)


def _mask_ip(ip: str) -> str:
    """脱敏 IP（P1-D11）：IPv4 只留前三段（192.168.1.x），IPv6 只留
    前四组，其余掩码。诊断导出外泄时不暴露完整内网地址。"""
    s = (ip or "").strip()
    if not s or s == "?":
        return "?"
    if ":" in s:
        # IPv6：保留前四组，其余掩码。
        groups = s.split(":")
        kept = [g for g in groups[:4] if g]
        return ":".join(kept) + "::x" if kept else "xxxx::x"
    parts = s.split(".")
    if len(parts) == 4 and all(p.isdigit() for p in parts):
        return ".".join(parts[:3]) + ".x"
    return "?"


def _ua_fp(ua: str) -> str:
    """从 UA 取稳定短指纹（bundle/版本/机型关键片段），不做哈希碰撞安全用途。"""
    s = ua or ""
    m = re.search(r"(com\.trim\.[a-z.]+|trimemedia-web)", s, re.I)
    core = (m.group(1).lower() if m else s[:24])
    tail = re.sub(r"[^a-z0-9.]+", "", s.lower())[-12:]
    return f"{core}|{tail}"[:48]


def reset() -> None:
    with _LOCK:
        _DEVICES.clear()


def record(ua: str, ip: str, method: str, path: str, query: str,
           status: int, origin: str, title: str = "", stage: str = "",
           note: str = "") -> None:
    """记录一条播放链路请求。

    origin: local=本插件构造；upstream=透传官方；mixed=先查官方再合并；redirect=302。
    title/stage/note: 尽量由播放路由补充（片名、环节、错误简述）。
    """
    global _SEQ
    cl = clientmod.parse_user_agent(ua)
    dev_id = f"{cl.kind}:{(ip or '?')}:{_ua_fp(ua)}"
    now = time.time()
    is_err = status >= 400
    with _LOCK:
        dev = _DEVICES.get(dev_id)
        if dev is None:
            dev = {"id": dev_id, "kind": cl.kind, "label": cl.label,
                   "ip": ip or "?", "ua": (ua or "")[:160],
                   "seen": now, "events": deque(maxlen=MAX_EVENTS_PER_DEVICE),
                   "errors": 0, "reqs": 0, "session": None,
                   # 错误时间戳环形队列：用于「最近 N 分钟错误数」滚动窗口。
                   # 累计 errors 会把历史（切线失败/源站临时 4xx）一直算在里面，
                   # 排查时容易误判「正在出错」，窗口值才代表此刻有没有问题。
                   "err_ts": deque(maxlen=ERR_TS_MAXLEN),
                   "last_status": 0, "last_path": ""}
            _DEVICES[dev_id] = dev
            if len(_DEVICES) > MAX_DEVICES:
                _DEVICES.popitem(last=False)
        else:
            _DEVICES.move_to_end(dev_id)
        dev["seen"] = now
        dev["reqs"] += 1
        dev["last_status"] = status
        dev["last_path"] = path
        if is_err:
            dev["errors"] += 1
            dev["err_ts"].append(now)
        ev = {"t": round(now, 3), "seq": _SEQ, "m": method,
              "p": (path + ("?" + query if query else ""))[:160],
              "status": status, "origin": origin,
              "stage": stage, "title": title[:80], "note": note[:120],
              # 播放验收会话标记：仅在「开始播放验收」后非空，供报告按会话隔离
              "acceptance_session": _SESSION_TAG,
              "err": is_err}
        _SEQ += 1
        dev["events"].append(ev)
        # 验收会话进行中：按 stage 各保底一份（浅拷贝），防止环形缓冲被
        # 高频 stage（seg/direct）刷穿后报告丢关键阶段事件。
        if _SESSION_TAG and stage in _ACCEPTANCE_STAGES:
            keep = dev.setdefault("_acc_keep", {})
            dq = keep.setdefault(stage, deque(maxlen=_ACCEPTANCE_PER_STAGE_KEEP))
            dq.append(dict(ev))
        # 维护“当前播放会话”：出现播放/分片类请求即更新；记录片名与最后活跃时间。
        is_play_stage = stage in ("play", "media", "hls", "seg", "direct")
        if title and is_play_stage:
            sess = dev.get("session") or {}
            # 切换到不同片名：开新会话，清掉上一部的错误标记
            if sess.get("title") and sess["title"] != title:
                sess = {}
            sess["title"] = title
            sess["stage"] = stage
            sess["status"] = status
            sess["at"] = round(now, 3)
            sess["path"] = path
            if is_err:
                sess["error"] = f"{status} {note or path}"[:120]
            else:
                # 成功的起播/清单/分片，说明上一次错误已恢复
                sess.pop("error", None)
            dev["session"] = sess
        elif is_play_stage:
            # 无片名（如未绑定 mg）：仅刷新活跃时间，不覆盖已有会话的片名/错误
            sess = dev.get("session")
            if sess is not None:
                sess["at"] = round(now, 3)
                sess["status"] = status
                if is_err:
                    sess["error"] = f"{status} {note or path}"[:120]
                elif status < 400:
                    sess.pop("error", None)


def _merged_events(dev: dict) -> list[dict]:
    """设备最近 30 条事件（新→旧），验收会话期间把按 stage 保底的条目并入。

    无会话时与旧行为完全一致；有会话时环形缓冲里已有的条目优先（它包含
    全部 stage 的真实时序），缺的 stage 用保底队列补——同一 seq 只算一条。
    首页/搜索往往发生在起播前几分钟、早已滚出 60 条环形窗口，而验收报告
    恰恰需要看到这些早期关键阶段（真机 2026-11-26 的教训）。
    """
    # 会话已结束（clear 清掉 _acc_keep）：与旧行为完全一致。
    if not _SESSION_TAG or not (dev.get("_acc_keep") or {}):
        return list(dev["events"])[-30:][::-1]
    seen: set[int] = set(e.get("seq", -1) for e in dev["events"])
    merged: list[dict] = list(dev["events"])
    for stage_dq in (dev.get("_acc_keep") or {}).values():
        for ev in stage_dq:
            if ev.get("seq", -1) not in seen:
                merged.append(ev)
                seen.add(ev.get("seq", -1))
    merged.sort(key=lambda e: e.get("seq", 0))
    if len(merged) > 30:
        # 截断时先保证「每个 stage 各留 1 条最新」，再按 seq 新→旧补足。
        by_stage: dict[str, dict] = {}
        for ev in merged:
            by_stage.setdefault(ev.get("stage", ""), {})[ev.get("seq", 0)] = ev
        picked: list[dict] = []
        picked_seqs: set[int] = set()
        for seqmap in by_stage.values():
            top = max(seqmap)
            picked.append(seqmap[top])
            picked_seqs.add(top)
        rest = [e for e in merged if e.get("seq", 0) not in picked_seqs]
        rest.sort(key=lambda e: e.get("seq", 0), reverse=True)
        picked.extend(rest[:30 - len(picked)])
        picked.sort(key=lambda e: e.get("seq", 0))
        return picked[::-1]
    return merged[::-1]


def snapshot() -> dict:
    """返回给管理台的实时快照。

    只返回设备类型 + UA 指纹（P1-D11）：原始 IP 与完整 UA 不出
    snapshot——诊断导出外泄时不暴露内网地址与完整设备指纹。
    管理页仍可用 masked 的 ip（192.168.1.x）与 ua 指纹区分设备。
    """
    now = time.time()
    out = []
    with _LOCK:
        for dev in list(_DEVICES.values()):
            if now - dev["seen"] > 1800:
                continue
            sess = dev.get("session")
            active = bool(sess and now - sess.get("at", 0) < SESSION_TTL)
            masked_ip = _mask_ip(dev["ip"])
            out.append({
                "id": f"{dev['kind']}:{masked_ip}:{_ua_fp(dev['ua'])}",
                "kind": dev["kind"], "label": dev["label"],
                "ip": masked_ip, "ua": _ua_fp(dev["ua"]),
                "seen": round(dev["seen"], 1),
                "ago": round(now - dev["seen"], 1),
                "reqs": dev["reqs"], "errors": dev["errors"],
                # errors_recent：最近 ERROR_WINDOW 秒内的错误数（0 = 此刻链路正常）
                "errors_recent": sum(1 for t in dev["err_ts"]
                                     if now - t <= ERROR_WINDOW),
                "error_window_sec": ERROR_WINDOW,
                "last_status": dev["last_status"], "last_path": dev["last_path"],
                "active": active, "session": sess if active else None,
                "events": _merged_events(dev),
            })
    out.sort(key=lambda d: d["seen"], reverse=True)
    return {"now": round(now, 1), "devices": out}
