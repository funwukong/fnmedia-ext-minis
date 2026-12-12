#!/usr/bin/env python3
"""idj1 插件（.idjplugin / manifest+entry.js）的桥接（完整版特性 IDJ）。

idj1 是 iDuanJu 定义的插件协议：单文件 JS ``export default { home, category,
search, detail, play, ... }`` + ``host.*`` 宿主 RPC。本桥：

* 导入（订阅 JSON / .idjplugin 整包 / 裸 manifest+entry）到 assets/drpy/idj/sub/；
* 复用 drpy.py 的进程内 Node sidecar（JSONL，engine="idj" 分流到 idj_host.mjs）；
* 把插件输出映射为飞牛 OnlineTitle/Episode 结构供搜索/详情/播放链使用。

与 drpy 同级共用 sidecar 串行队列与 source_health 冷却，不新增运行时。
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import threading
import time
from pathlib import Path

import httpx

from fnlog import get_logger as _get_logger

_log = _get_logger("idj")

_ASSET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "drpy")
# 插件脚本放 state/ 而不是应用目录：fpk 升级会整目录替换 app，
# 放 assets 里会导致升级后全部 idj 源“脚本未就绪”。
_LEGACY_SUB_DIR = os.path.join(_ASSET, "idj", "sub")
_DEFAULT_SUB_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "state", "idj", "sub")
_SUB_DIR = _DEFAULT_SUB_DIR
_REG = os.path.join(_SUB_DIR, "plugins.json")
# 订阅源记录与插件健康记录都放 state/idj/sub/，随插件脚本一起跨升级保留；
# 与 plugins.json 分开，避免高频健康写入与导入写 registry 互相覆盖。
# 路径每次按 _SUB_DIR 派生（测试会改 _SUB_DIR 隔离目录）。
_HEALTH_LOCK = threading.RLock()
_HEALTH_CACHE: dict | None = None
_HEALTH_WRITTEN_AT: dict[str, float] = {}
_MAX_SCRIPT = 8 * 1024 * 1024
_MIGRATED = False


def _migrate_legacy() -> None:
    """旧版把脚本放在 proxy/assets/drpy/idj/sub；首次启动搬到 state/idj/sub。"""
    global _MIGRATED
    if _MIGRATED:
        return
    try:
        if os.path.abspath(_SUB_DIR) != os.path.abspath(_DEFAULT_SUB_DIR):
            return
        _MIGRATED = True
        if os.path.exists(_REG) or not os.path.isdir(_LEGACY_SUB_DIR):
            return
        if not os.path.exists(os.path.join(_LEGACY_SUB_DIR, "plugins.json")):
            return
        Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
        copied = 0
        for fn in os.listdir(_LEGACY_SUB_DIR):
            src = os.path.join(_LEGACY_SUB_DIR, fn)
            dst = os.path.join(_SUB_DIR, fn)
            if os.path.isfile(src) and not os.path.exists(dst):
                shutil.copy2(src, dst)
                copied += 1
        _log.info("idj scripts migrated to state dir: %s files", copied)
    except OSError:
        _log.debug("idj legacy migration failed", exc_info=True)


def _read_registry() -> dict:
    _migrate_legacy()
    try:
        return json.loads(Path(_REG).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        _log.debug("_read_registry failed", exc_info=True)
        return {}


def _write_registry(reg: dict) -> None:
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    tmp = Path(_REG).with_suffix(".tmp")
    tmp.write_text(json.dumps(reg, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(Path(_REG))


def _atomic_write_json(path: str, data) -> None:
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    tmp = Path(path).with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1),
                   encoding="utf-8")
    tmp.replace(Path(path))


def _subs_path() -> str:
    return os.path.join(_SUB_DIR, "subscriptions.json")


def _health_path() -> str:
    return os.path.join(_SUB_DIR, "health.json")


def subscriptions() -> list[dict]:
    """已保存的订阅源（URL 导入时自动记录），供一键更新。"""
    try:
        data = json.loads(Path(_subs_path()).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        _log.debug("idj subscriptions read failed", exc_info=True)
        return []
    rows = data.get("subscriptions") if isinstance(data, dict) else data
    return [dict(x) for x in rows if isinstance(x, dict) and x.get("url")] \
        if isinstance(rows, list) else []


def _record_subscription(url: str, *, name: str = "", result: dict | None = None,
                         error: str = "") -> None:
    """记录/更新一个订阅源的导入结果（成功或失败都记，管理页可见）。"""
    url = str(url or "").strip()
    if not url:
        return
    rows = subscriptions()
    row = next((x for x in rows if x.get("url") == url), None)
    if row is None:
        row = {"url": url}
        rows.append(row)
    if name:
        row["name"] = name
    row["last_checked_at"] = int(time.time())
    if error:
        row["last_error"] = error[:200]
    else:
        row["last_error"] = ""
        row["last_import_at"] = int(time.time())
        if result is not None:
            row["last_added"] = int(result.get("added") or 0)
            row["last_updated"] = int(result.get("updated") or 0)
            row["last_errors"] = len(result.get("errors") or [])
            row["plugin_count"] = len(result.get("items") or [])
    try:
        _atomic_write_json(_subs_path(), {"subscriptions": rows})
    except OSError:
        _log.debug("idj subscription record failed", exc_info=True)


def remove_subscription(url: str) -> bool:
    url = str(url or "").strip()
    rows = subscriptions()
    kept = [x for x in rows if x.get("url") != url]
    if len(kept) == len(rows):
        return False
    try:
        _atomic_write_json(_subs_path(), {"subscriptions": kept})
    except OSError:
        _log.debug("idj subscription remove failed", exc_info=True)
        return False
    return True


def _read_health() -> dict:
    global _HEALTH_CACHE
    with _HEALTH_LOCK:
        if _HEALTH_CACHE is not None:
            return _HEALTH_CACHE
        try:
            data = json.loads(Path(_health_path()).read_text(encoding="utf-8"))
            _HEALTH_CACHE = data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            _log.debug("idj health read failed", exc_info=True)
            _HEALTH_CACHE = {}
        return _HEALTH_CACHE


def health_snapshot() -> dict:
    with _HEALTH_LOCK:
        return {k: dict(v) for k, v in _read_health().items()
                if isinstance(v, dict)}


def _record_health(key: str, ok: bool, ms: float, error: str = "",
                   method: str = "") -> None:
    """记录一次插件调用结果。落盘节流：状态变化立即写，同状态 30 秒写一次，
    避免搜索扇出时每调一次就重写文件。"""
    if not key:
        return
    now = time.time()
    with _HEALTH_LOCK:
        data = _read_health()
        old = data.get(key) or {}
        row = {"ok": bool(ok), "ms": int(ms), "at": int(now),
               "method": method, "error": str(error or "")[:160]}
        if ok:
            row["last_ok_at"] = int(now)
        elif old.get("last_ok_at"):
            row["last_ok_at"] = old["last_ok_at"]
        data[key] = row
        if (old.get("ok") == row["ok"]
                and now - _HEALTH_WRITTEN_AT.get(key, 0.0) < 30.0):
            return
        _HEALTH_WRITTEN_AT[key] = now
        try:
            _atomic_write_json(_health_path(), data)
        except OSError:
            _log.debug("idj health write failed", exc_info=True)


def health_rank(key: str) -> tuple:
    """搜索排队优先级：健康且快的最前，未探测居中，失败的最后。"""
    row = _read_health().get(str(key or "")) or {}
    if row.get("ok"):
        return (0, int(row.get("ms") or 99999))
    if not row:
        return (1, 0)
    return (2, int(row.get("ms") or 0))


def _loads_json(text: str, what: str):
    """解析订阅/manifest/整包 JSON；返回网页或坏 JSON 时给可读原因。

    订阅地址失效后常被站点回落到主页 HTML，旧实现只报 JSON 解析错误，
    用户看不出是地址死了（2026-12-12 xduo /idj/ 路径消失即此情形）。
    """
    body = str(text or "").lstrip("\ufeff \t\r\n")
    if body.startswith("<"):
        raise ValueError(
            f"{what}返回的是网页（HTML）而非 JSON，地址可能已失效或迁移，"
            "请确认新的订阅地址")
    try:
        return json.loads(body)
    except ValueError:
        _log.debug("idj json parse failed: %s", what, exc_info=True)
        raise ValueError(
            f"{what}不是合法 JSON，地址可能已失效或迁移，请确认新的订阅地址"
        ) from None


def _script_path(key: str) -> str:
    return os.path.join(_SUB_DIR, key + ".js")


def _prune_orphan_scripts(reg: dict) -> list[str]:
    """Delete plugin scripts no longer referenced by the registry (item F).

    A plugin upgrade changes the derived key (id|version|md5), so the old
    <key>.js stays on disk forever. Registry is the single source of truth.
    """
    keep = {str(k) + ".js" for k in reg}
    removed: list[str] = []
    try:
        names = os.listdir(_SUB_DIR)
    except OSError:
        return removed
    for fn in names:
        if not fn.endswith(".js") or fn in keep:
            continue
        try:
            os.unlink(os.path.join(_SUB_DIR, fn))
            removed.append(fn)
        except OSError:
            _log.debug("idj prune failed: %s", fn, exc_info=True)
    if removed:
        _log.info("idj pruned orphan scripts: %s", ", ".join(sorted(removed)))
    return removed


def _sha256_b64(data: bytes) -> str:
    return "sha256-" + base64.b64encode(hashlib.sha256(data).digest()).decode()


def _plugin_id(manifest: dict) -> str:
    pid = str(manifest.get("id") or "").strip()
    if pid:
        return pid
    n = str(manifest.get("name") or "idj")
    return "idj-" + hashlib.md5(n.encode()).hexdigest()[:10]


def _check_integrity(manifest: dict, entry: str, source: str) -> bool:
    """manifest.integrity.files[entry] = sha256-<base64>；缺声明则跳过比对。

    返回 True=已校验通过，False=无声明（未校验）。无声明的插件仍可安装
    （多数第三方订阅无 integrity，默认拒绝会断掉现有订阅），但 _install
    会把 integrity_verified=False 记进 registry 与返回结果，管理页可
    明确标注“未校验”（P1-D6）。
    """
    integ = (manifest.get("integrity") or {}).get("files") or {}
    declared = integ.get(entry)
    if not declared:
        _log.warning("idj 插件无 integrity 声明，未校验: %s",
                     str(manifest.get("name") or manifest.get("id") or entry))
        return False
    actual = _sha256_b64(source.encode("utf-8"))
    if declared != actual:
        raise ValueError(f"插件校验失败：{entry} 的哈希与 manifest 声明不一致")
    return True


def _site_for(manifest: dict, entry_source: str, key: str) -> dict:
    """manifest + 入口源码 → sidecar site dict。

    integrity 由调用方 _install 事先校验（避免重复记日志），这里只组装 site。
    """
    entry = str(manifest.get("entry") or "main.js")
    perms = manifest.get("permissions") or {}
    pid = _plugin_id(manifest)
    return {
        "id": pid,
        "name": str(manifest.get("name") or pid),
        "version": str(manifest.get("version") or ""),
        "engine": "idj",
        # 绝对路径：idj_host.mjs 对绝对路径直接读取，升级/目录变化不受影响。
        "script": _script_path(key),
        "entry": entry,
        "permissions": {
            "http": [str(x) for x in (perms.get("http") or [])],
            "media": [str(x) for x in (perms.get("media") or [])],
        },
        "settings": manifest.get("settings") or {},
        "type": str(manifest.get("type") or "video"),
        "adult": bool(manifest.get("adult", False)),
    }


def _validate_download_url(url: str) -> None:
    """下载前 SSRF 拦截（P1-D6），与运行时沙箱 idj_host.mjs 的
    checkAllowed 同口径：只许 http(s)、禁 URL 凭证、禁 IP 直连、
    禁 localhost/内网后缀；域名解析后逐个 IP 校验（防 DNS 指向内网）。
    端口不校验（自建订阅常用非标准端口，端口本身不是 SSRF 向量）。
    DNS 解析失败时放行（httpx 自会报错），不因 DNS 抖动误杀正常下载。
    """
    import ipaddress
    import socket
    from urllib.parse import urlsplit
    try:
        parts = urlsplit(url)
    except ValueError:
        raise ValueError(f"下载地址无效: {url}")
    if parts.scheme not in ("http", "https"):
        raise ValueError(f"下载地址只支持 http(s): {url}")
    if parts.username or parts.password:
        raise ValueError("下载地址不可携带凭证")
    host = (parts.hostname or "").strip().lower()
    if not host:
        raise ValueError(f"下载地址无主机名: {url}")
    if (host == "localhost" or host.endswith((".local", ".lan", ".internal"))
            or host.endswith(".home.arpa")):
        raise ValueError(f"下载地址禁内网主机: {host}")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        # 沙箱禁一切 IP 直连（含公网 IP），防 DNS 重绑定与直连探测。
        raise ValueError(f"下载地址禁 IP 直连，请用域名: {host}")
    # 域名：解析后逐个 IP 校验（防 DNS 指向内网）。
    try:
        infos = socket.getaddrinfo(
            host, 443 if parts.scheme == "https" else 80,
            proto=socket.IPPROTO_TCP)
    except (socket.gaierror, OSError):
        return  # 解析失败时放行，httpx 自会报错
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        try:
            rip = ipaddress.ip_address(sockaddr[0])
        except ValueError:
            continue
        if not rip.is_global:
            raise ValueError(f"下载地址解析到内网 IP: {host} -> {rip}")


def _download(url: str, timeout: float = 15.0) -> str:
    """拉取订阅/manifest/入口 JS。"""
    _validate_download_url(url)
    with httpx.Client(timeout=timeout, follow_redirects=True,
                      headers={"User-Agent": "fnmedia-ext/1.2.17"}) as c:
        r = c.get(url)
        r.raise_for_status()
        data = r.content
        if len(data) > _MAX_SCRIPT:
            raise ValueError(f"响应超过 {_MAX_SCRIPT // 1024 // 1024}MB 上限: {url}")
        return data.decode("utf-8", "replace")


def parse_bundle(text: str) -> tuple[dict, str]:
    """.idjplugin 整包（JSON {manifest, files:{entry: src}}）→ (manifest, source)。"""
    obj = _loads_json(text, ".idjplugin 整包")
    if not isinstance(obj, dict) or "manifest" not in obj:
        raise ValueError("不是合法的 .idjplugin（需要 {\"manifest\":…, \"files\":…}）")
    manifest = obj["manifest"]
    files = obj.get("files") or {}
    entry = str(manifest.get("entry") or "main.js")
    source = files.get(entry)
    if not isinstance(source, str):
        raise ValueError(f"缺少入口文件 {entry}")
    return manifest, source


def _entry_md5(manifest: dict, source: str) -> str:
    return hashlib.md5(source.encode("utf-8")).hexdigest()


def _install(name: str, manifest: dict, source: str,
             reg: dict, *, action: str = "add") -> dict:
    """校验 integrity → 写脚本落盘 → 更新 registry → 注册进 config.sources。

    单一事实来源 = config.sources：导入后插件即出现在「资源站」列表，可单独
    启用/停用/删除（走既有 /v/api/ext/config 与 source/delete 路径）。
    """
    verified = _check_integrity(manifest, str(manifest.get("entry") or "main.js"), source)
    key = hashlib.sha1(
        (str(manifest.get("id") or "") + "|" + str(manifest.get("version") or "") +
         "|" + _entry_md5(manifest, source)).encode()).hexdigest()[:14]
    spath = _script_path(key)
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    Path(spath).write_text(source, encoding="utf-8")
    site = _site_for(manifest, source, key)
    disp = name or str(manifest.get("name") or site["id"])
    # 同插件 id 的旧版（key 含版本号，升版必换 key）：替换而非并存，
    # 否则新旧两份一起进搜索，旧的坏了还占 sidecar 队列。
    # 启用位与独立库标记从旧版继承，用户不用升版后重新勾。
    old_keys = [k for k, r in reg.items()
                if k != key and str((r.get("site") or {}).get("id") or "")
                == site["id"]]
    cfg_rows = _config_idj_rows()
    if key in reg:
        reg[key].update({"name": disp, "script": f"idj/sub/{key}.js",
                         "site": site, "enabled": bool(reg[key].get("enabled", True)),
                         "integrity_verified": verified})
        en = reg[key]["enabled"]
        change = "updated"
    else:
        en = True
        if old_keys:
            old_row = cfg_rows.get("idj-" + old_keys[0]) or {}
            en = bool(old_row.get(
                "enabled", reg[old_keys[0]].get("enabled", True)))
        reg[key] = {"key": key, "name": disp, "script": f"idj/sub/{key}.js",
                    "site": site, "enabled": en,
                    "integrity_verified": verified}
        change = "updated" if old_keys else action
    standalone = bool((cfg_rows.get("idj-" + key) or {}).get("standalone")) or any(
        bool((cfg_rows.get("idj-" + k) or {}).get("standalone"))
        for k in old_keys)
    # 同步到 config.sources（kind=idj，保留 _script_key 关联）
    _register_in_config(site, key, disp, en)
    replaced = []
    for old_key in old_keys:
        replaced.append(str(reg.pop(old_key, {}).get("name") or old_key))
        _remove_config_source("idj-" + old_key)
        try:
            os.unlink(_script_path(old_key))
        except OSError:
            _log.debug("idj old script unlink failed: %s", old_key,
                       exc_info=True)
    if standalone:
        _set_config_standalone("idj-" + key, True)
    if replaced:
        _log.info("idj 插件升版替换旧版: %s -> %s (%s)",
                  ", ".join(replaced), disp, site.get("version") or "?")
    return {"key": key, "name": disp, "enabled": en, "change": change,
            "version": site.get("version") or "",
            "plugin_id": site["id"], "replaced": replaced,
            "integrity_verified": verified}


def _config_idj_rows() -> dict:
    try:
        from config import config as _cfg
        return {str(x.get("id")): dict(x) for x in _cfg.all_sources()
                if str(x.get("kind") or "") == "idj"}
    except (ImportError, OSError, RuntimeError):
        _log.debug("_config_idj_rows failed", exc_info=True)
        return {}


def _remove_config_source(sid: str) -> None:
    # 直接删 config 行，不走 remove_remote：registry 正在批量导入的内存
    # 副本里，remove_remote 读磁盘旧 registry 会把中间状态写回。
    try:
        from config import config as _cfg
        _cfg.remove_source(sid)
    except (ImportError, OSError, RuntimeError):
        _log.debug("_remove_config_source failed: %s", sid, exc_info=True)


def _set_config_standalone(sid: str, on: bool) -> None:
    try:
        from config import config as _cfg
        _cfg.set_standalone(sid, bool(on))
    except (ImportError, OSError, RuntimeError):
        _log.debug("_set_config_standalone failed: %s", sid, exc_info=True)


def _register_in_config(site: dict, key: str, disp: str, enabled: bool) -> None:
    """把插件写进 config.sources（存在则更新；id = idj-<key>）。"""
    try:
        from config import config as _cfg
        row = {
            "id": f"idj-{key}",
            "name": disp,
            "api": f"idj://{key}",
            "kind": "idj",
            "enabled": bool(enabled),
            "builtin": False,
            "standalone": False,
            "adult": bool(site.get("adult")),
            "type": site.get("type", "video"),
            "_script_key": key,
            "permissions": site.get("permissions") or {},
            "settings": site.get("settings") or {},
        }
        _cfg.import_idj_sources([row])
    except Exception:
        _log.debug("_register_in_config failed", exc_info=True)


def import_bundle(bundle_text: str, name: str = "") -> list[dict]:
    """导入单个 .idjplugin 整包。"""
    manifest, source = parse_bundle(bundle_text)
    reg = _read_registry()
    out = [_install(name, manifest, source, reg)]
    _write_registry(reg)
    _prune_orphan_scripts(reg)
    return out


_IMPORT_WORKERS = 6
# 导入整批总预算（秒，P1-D7）：42 个插件 6 路并发时最坏 210 秒，
# 管理请求会挂数分钟；超时未完成的插件记一条错误，返回部分结果。
_IMPORT_TOTAL_BUDGET = 120.0
_FILTER_MSG = "影视库过滤：novel/music"
_FILTER_TYPES = {"novel", "novel·a", "novel.a", "music"}
_FILTER_WORDS = ("novel", "小说", "music", "音乐", "mv")


def _is_filtered(name: str, ptype: str) -> bool:
    """影视库只接入视频插件：小说/音乐（含 MV）一律过滤。"""
    low = (name + " " + ptype).lower()
    return ptype in _FILTER_TYPES or any(x in low for x in _FILTER_WORDS)


def _fetch_one(p: dict, base: str) -> tuple:
    """并行阶段：解析单个订阅项的 manifest 与入口源码（不写盘）。"""
    pname = str(p.get("name") or "").strip()
    ptype = str(p.get("type") or p.get("kind") or "").strip().lower()
    if _is_filtered(pname, ptype):
        return ("filtered", pname)
    murl = str(p.get("manifest") or "").strip()
    if murl.startswith(("http://", "https://")):
        mtext = _download(murl)
        mbase = murl.rpartition("/")[0]
    elif base and murl and not murl.startswith(("/", "file:")):
        # 仅支持订阅同目录相对路径；file:// 会变成任意本地文件读取，不提供。
        mt = (base + "/" + murl.lstrip("/")) if base else murl
        mtext = _download(mt)
        mbase = base
    else:
        raise ValueError("manifest 地址无效（仅支持 http(s) 或订阅内相对路径）")
    manifest, source = _fetch_manifest_entry(mtext, mbase)
    mtype = str(manifest.get("type") or "video").strip().lower()
    mname = str(manifest.get("name") or pname).strip()
    if _is_filtered(mname, mtype):
        return ("filtered", pname or mname)
    return ("ok", pname, manifest, source)


def import_subscription(url: str, *, text: str | None = None) -> dict:
    """导入并记录订阅源（URL 导入才记录，粘贴/上传文本不记）。"""
    try:
        result = _import_subscription_inner(url, text=text)
    except (ValueError, OSError, RuntimeError) as exc:
        if url and text is None:
            _record_subscription(url, error=str(exc))
        raise
    if url and text is None:
        _record_subscription(url, name=str(result.get("name") or ""),
                             result=result)
    return result


def _import_subscription_inner(url: str, *, text: str | None = None) -> dict:
    """导入 idj 插件订阅。

    支持三类输入：
      - 订阅 JSON（{name, plugins:[{manifest: 绝对|相对}, ...] , cms:[]}）
      - .idjplugin 整包（JSON {manifest, files}）
    相对 manifest 解析到订阅地址同目录；manifest 的 entry 脚本拉同目录 <entry>
    （不存在的先试 <entry>.idjplugin）。

    下载阶段并发（_IMPORT_WORKERS 路），落盘/注册阶段串行，避免 40+ 个插件
    串行下载把管理页卡住数分钟。
    """
    from concurrent.futures import ThreadPoolExecutor

    if text is not None:
        body = text
    else:
        try:
            body = _download(url)
        except httpx.HTTPStatusError as exc:
            _log.debug("idj subscription http failed: %s", url, exc_info=True)
            raise ValueError(
                f"订阅地址请求失败（HTTP {exc.response.status_code}），"
                "地址可能已失效或迁移，请确认新的订阅地址") from None
        except httpx.HTTPError as exc:
            _log.debug("idj subscription fetch failed: %s", url, exc_info=True)
            raise ValueError(
                f"订阅地址拉取失败（{type(exc).__name__}），"
                "请检查地址与网络后重试") from None
    base = url.rpartition("/")[0] if url and "/" in url else ""
    obj = _loads_json(body, "订阅地址")
    if not isinstance(obj, dict):
        raise ValueError("订阅 JSON 顶层必须是对象")
    if "plugins" not in obj and "manifest" in obj and "files" in obj:
        items = import_bundle(body)
        return {"name": str((obj.get("manifest") or {}).get("name") or ""),
                "added": sum(1 for x in items if x["change"] == "add"),
                "updated": sum(1 for x in items if x["change"] == "updated"),
                "items": items, "errors": []}
    if "plugins" not in obj:
        raise ValueError("订阅缺少 plugins 数组（或不是 .idjplugin 整包）")

    reg = _read_registry()
    out, errors = [], []
    todo = [p for p in (obj.get("plugins") or []) if isinstance(p, dict)]
    results: list[tuple] = []
    if todo:
        # 整批总预算 120 秒（P1-D7）：42 个插件 6 路并发时最坏 210 秒，
        # 管理请求会挂数分钟；超时未完成的插件记一条错误，返回部分结果。
        import time as _time
        _deadline = _time.monotonic() + _IMPORT_TOTAL_BUDGET
        ex = ThreadPoolExecutor(
            max_workers=min(_IMPORT_WORKERS, len(todo)))
        try:
            futures = [ex.submit(_fetch_one, p, base) for p in todo]
            for p, fut in zip(todo, futures):
                _left = _deadline - _time.monotonic()
                if _left <= 0:
                    results.append(("error", str(p.get("name") or "").strip(),
                                    TimeoutError("导入总预算 120 秒已用完")))
                    continue
                try:
                    results.append(fut.result(timeout=_left))
                except Exception as exc:  # 单条失败不影响整包
                    results.append(("error", str(p.get("name") or "").strip(), exc))
        finally:
            # 不等未完成的下载：取消排队任务，在途线程随后台完成（结果丢弃）。
            ex.shutdown(wait=False, cancel_futures=True)
    for res in results:
        kind = res[0]
        if kind == "filtered":
            errors.append({"name": res[1], "error": _FILTER_MSG})
            continue
        if kind == "error":
            pname, exc = res[1], res[2]
            _log.warning("idj 订阅项失败 name=%s err=%s", pname, exc)
            errors.append({"name": pname, "error": str(exc)[:120]})
            continue
        _, pname, manifest, source = res
        try:
            out.append(_install(pname, manifest, source, reg, action="add"))
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
            _log.warning("idj 订阅项安装失败 name=%s err=%s", pname, exc)
            errors.append({"name": pname, "error": str(exc)[:120]})
    _write_registry(reg)
    _prune_orphan_scripts(reg)
    return {"name": str(obj.get("name") or ""),
            "added": sum(1 for r in out if r["change"] == "add"),
            "updated": sum(1 for r in out if r["change"] == "updated"),
            "items": out, "errors": errors}


def _fetch_manifest_entry(mtext: str, base: str) -> tuple[dict, str]:
    """从 manifest 文本取入口源码（整包优先，其次同目录 entry/entry.idjplugin）。"""
    obj = _loads_json(mtext, "插件 manifest 地址")
    if not isinstance(obj, dict):
        raise ValueError("manifest 不是合法 JSON")
    if "manifest" in obj and "files" in obj:
        return parse_bundle(mtext)
    entry = str(obj.get("entry") or "main.js")
    for cand in (entry, entry + ".idjplugin"):
        try:
            src = _download(base + "/" + cand.lstrip("/"))
            return obj, src
        except httpx.HTTPError:
            continue
    files = obj.get("files") or {}
    if isinstance(files, dict) and entry in files:
        return obj, str(files[entry])
    raise ValueError(f"无法获取入口脚本 {entry}（尝试了 {entry} 与其 .idjplugin）")


def remote_sources() -> list[dict]:
    """已注册 idj 插件 → 源定义（从 config.sources 读取，脚本就绪才返回）。

    单一事实来源 = config.sources（资源站列表就是它）。enabled 以 config 为准；
    script_ready 每次都查盘。
    """
    out = []
    try:
        from config import config as _cfg
        rows = [dict(x) for x in _cfg.all_sources()
                if str(x.get("kind") or "") == "idj"]
    except (ImportError, OSError, RuntimeError):
        _log.debug("remote_sources config read failed", exc_info=True)
        rows = []
    for src in rows:
        key = str(src.get("_script_key") or "")
        if not key or not os.path.exists(_script_path(key)):
            continue
        out.append(src)
    if out:
        return out
    # 回退：config 尚未注册（降级/迁移期）时按 registry 出源，保证既有源可播。
    try:
        from config import config as _cfg
    except (ImportError, RuntimeError):
        _cfg = None
    for key, r in _read_registry().items():
        if not r.get("enabled"):
            continue
        site = r.get("site") or {}
        spath = _script_path(key)
        if not os.path.exists(spath):
            continue
        src = dict(site)
        src.update({
            "id": f"idj-{key}",
            "name": r.get("name") or key,
            "api": f"idj://{key}",
            "kind": "idj",
            "enabled": True,
            "builtin": False,
            "adult": bool(site.get("adult")),
            "type": site.get("type", "video"),
            "_script_key": key,
        })
        out.append(src)
    return out


def remote_status(include_all: bool = True) -> list[dict]:
    """插件列表（管理页「已安装插件」）。

    enabled 以 config.sources（资源站列表）为准——资源站行的启用/停用会
    立即反映到这里，避免双入口状态分叉。
    """
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    health = health_snapshot()
    out = []
    for key, r in reg.items():
        spath = _script_path(key)
        site = r.get("site") or {}
        row = cfg_rows.get("idj-" + key) or {}
        out.append({
            "key": key,
            "id": "idj-" + key,
            "plugin_id": str(site.get("id") or ""),
            "name": r.get("name", key),
            "version": str(site.get("version") or ""),
            "type": site.get("type", "video"),
            "adult": bool(site.get("adult")),
            "enabled": bool(row.get("enabled", r.get("enabled"))),
            "standalone": bool(row.get("standalone")),
            "script_ready": os.path.exists(spath) and os.path.getsize(spath) > 0,
            "script": r.get("script", ""),
            "health": health.get(key) or None,
        })
    return out


def set_remote_enabled(key: str, on: bool) -> bool:
    reg = _read_registry()
    if key not in reg:
        return False
    if on and not (os.path.exists(_script_path(key))
                   and os.path.getsize(_script_path(key)) > 0):
        return False
    reg[key]["enabled"] = bool(on)
    _write_registry(reg)
    # 同步 config.sources（资源站列表启用位）
    try:
        from config import config as _cfg
        _cfg.set_source_enabled(f"idj-{key}", bool(on))
    except (ImportError, OSError, RuntimeError):
        _log.debug("set_remote_enabled config sync failed", exc_info=True)
    return True


def remove_remote(key: str) -> bool:
    reg = _read_registry()
    if key not in reg:
        return False
    reg.pop(key)
    _write_registry(reg)
    try:
        os.unlink(_script_path(key))
    except OSError:
        _log.debug("remove_remote script unlink failed: %s", key,
                   exc_info=True)
    # 同步移除 config.sources 里的 idj 源
    try:
        from config import config as _cfg
        _cfg.remove_source(f"idj-{key}")
    except (ImportError, OSError, RuntimeError):
        _log.debug("remove_remote config sync failed", exc_info=True)
    return True


def bulk_set_enabled(keys: list[str], on: bool) -> dict:
    """批量启停：registry 与 config 各落盘一次，不逐个写 42 遍。"""
    reg = _read_registry()
    done, failed = [], []
    for key in keys:
        key = str(key or "")
        if key not in reg:
            failed.append(key)
            continue
        if on and not (os.path.exists(_script_path(key))
                       and os.path.getsize(_script_path(key)) > 0):
            failed.append(key)
            continue
        reg[key]["enabled"] = bool(on)
        done.append(key)
    if done:
        _write_registry(reg)
        try:
            from config import config as _cfg
            _cfg.set_sources_enabled(["idj-" + k for k in done], bool(on))
        except (ImportError, OSError, RuntimeError):
            _log.debug("bulk_set_enabled config sync failed", exc_info=True)
    return {"enabled": bool(on), "done": len(done), "failed": failed}


def unhealthy_keys() -> list[str]:
    """最近一次调用失败的插件 key（供一键停用坏插件）。"""
    return [k for k, v in health_snapshot().items()
            if isinstance(v, dict) and v.get("ok") is False]


def dedupe_existing() -> dict:
    """清理已并存的同插件 id 重复份（旧版升版遗留）。

    每组保留一份：优先已启用、脚本就绪、带版本号的；其余删除。
    只在管理页手动触发，不自动删。
    """
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    groups: dict[str, list[str]] = {}
    for key, r in reg.items():
        pid = str((r.get("site") or {}).get("id") or r.get("name") or key)
        groups.setdefault(pid, []).append(key)

    def _score(key: str) -> tuple:
        r = reg[key]
        row = cfg_rows.get("idj-" + key) or {}
        ready = os.path.exists(_script_path(key)) \
            and os.path.getsize(_script_path(key)) > 0
        return (bool(row.get("enabled", r.get("enabled"))), ready,
                bool((r.get("site") or {}).get("version")))

    removed = []
    for pid, keys in groups.items():
        if len(keys) < 2:
            continue
        keep = max(keys, key=_score)
        # 独立库标记转移到保留份（启用位已由 _score 优先保留已启用的）
        want_standalone = any(
            bool((cfg_rows.get("idj-" + k) or {}).get("standalone"))
            for k in keys)
        for key in keys:
            if key == keep:
                continue
            name = str(reg[key].get("name") or key)
            if remove_remote(key):
                removed.append(name)
        if want_standalone:
            _set_config_standalone("idj-" + keep, True)
    return {"removed": removed, "removed_count": len(removed)}


def clear_standalone() -> dict:
    """一键取消全部 idj 独立库标记（standalone）。"""
    try:
        from config import config as _cfg
        n = _cfg.clear_standalone(kind="idj")
    except (ImportError, OSError, RuntimeError):
        _log.debug("clear_standalone failed", exc_info=True)
        n = 0
    return {"cleared": int(n or 0)}


def health_probe(keys: list[str] | None = None, *,
                 per_timeout: float = 5.0,
                 budget: float = 90.0) -> dict:
    """逐个插件跑一次 search("a") 探活（sidecar 串行，只能逐个）。

    总预算内探不完的记 skipped，不让管理请求挂数分钟。
    结果经 _call 记入 health.json，管理页列表直接显示。
    """
    reg = _read_registry()
    cfg_rows = _config_idj_rows()
    want = [str(k) for k in keys] if keys else list(reg.keys())
    deadline = time.monotonic() + budget
    results, skipped = [], []
    for key in want:
        if key not in reg:
            skipped.append(key)
            continue
        if time.monotonic() >= deadline:
            skipped.append(key)
            continue
        source = {"id": "idj-" + key, "kind": "idj", "_script_key": key,
                  "name": reg[key].get("name") or key}
        t0 = time.monotonic()
        try:
            res = search(source, "a", 1, timeout=per_timeout)
            rows = (res.get("items") or []) if isinstance(res, dict) \
                else (res or [])
            results.append({"key": key, "name": source["name"], "ok": True,
                            "ms": int((time.monotonic() - t0) * 1000),
                            "count": len(rows), "error": ""})
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
            _log.debug("idj health probe failed: %s", key, exc_info=True)
            results.append({"key": key, "name": source["name"], "ok": False,
                            "ms": int((time.monotonic() - t0) * 1000),
                            "count": 0, "error": str(exc)[:160]})
    return {"results": results, "skipped": skipped,
            "ok_count": sum(1 for r in results if r["ok"]),
            "fail_count": sum(1 for r in results if not r["ok"])}


def _site(source: dict) -> dict:
    """providers source → sidecar site（脚本就绪性检查）。"""
    key = source.get("_script_key") or ""
    r = _read_registry().get(key) or {}
    site = dict(r.get("site") or {})
    # 一律用当前 state 目录的绝对路径：旧 registry（相对路径）迁移后也能播。
    site["script"] = _script_path(key)
    site.setdefault("permissions", {})
    spath = _script_path(key)
    if not os.path.exists(spath):
        raise RuntimeError(f"idj 插件脚本缺失 {spath}")
    return site


def export_payload(rows: list[dict]) -> tuple[list[dict], dict[str, str]]:
    """导出资源站用的 idj 附件：registry site 元数据 + 脚本 base64。

    跨设备导入时脚本正文必须一起带走，否则只有 ``idj://key`` 空壳。
    """
    reg = _read_registry()
    out: list[dict] = []
    scripts: dict[str, str] = {}
    for row in rows:
        item = dict(row)
        key = str(item.get("_script_key") or "")
        if key:
            item["site"] = dict((reg.get(key) or {}).get("site") or {})
            spath = _script_path(key)
            try:
                if os.path.exists(spath) and os.path.getsize(spath) <= _MAX_SCRIPT:
                    scripts[key] = base64.b64encode(
                        Path(spath).read_bytes()).decode()
            except OSError:
                _log.debug("export idj script failed: %s", key, exc_info=True)
        out.append(item)
    return out, scripts


def import_payload(rows: list[dict], scripts: dict[str, str]) -> int:
    """从导出的 ``{idj_sources, idj_scripts}`` 恢复脚本与 registry 条目。"""
    if not isinstance(scripts, dict):
        return 0
    reg = _read_registry()
    by_key = {str(r.get("_script_key") or ""): r for r in rows if isinstance(r, dict)}
    restored = 0
    for key, b64 in scripts.items():
        row = by_key.get(str(key))
        if not row or not isinstance(b64, str):
            continue
        try:
            data = base64.b64decode(b64, validate=True)
        except Exception:  # noqa: BLE001
            _log.debug("idj import: bad base64 for %s", key, exc_info=True)
            continue
        if not data or len(data) > _MAX_SCRIPT:
            continue
        try:
            Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
            Path(_script_path(str(key))).write_bytes(data)
        except OSError:
            _log.warning("idj import: write script failed: %s", key, exc_info=True)
            continue
        site = dict(row.get("site") or {})
        site.update({
            "engine": "idj",
            "script": _script_path(str(key)),
            "id": site.get("id") or row.get("id") or f"idj-{key}",
            "name": site.get("name") or row.get("name") or str(key),
            "entry": site.get("entry") or "main.js",
            "permissions": site.get("permissions") or row.get("permissions") or {},
            "settings": site.get("settings") or row.get("settings") or {},
            "type": row.get("type") or site.get("type") or "video",
            "adult": bool(row.get("adult", site.get("adult", False))),
        })
        reg[str(key)] = {
            "key": str(key),
            "name": row.get("name") or site["name"],
            "script": _script_path(str(key)),
            "enabled": bool(row.get("enabled", True)),
            "site": site,
        }
        restored += 1
    if restored:
        _write_registry(reg)
    return restored


def _call(source: dict, method: str, arg: dict | None = None,
          timeout: float | None = None):
    import drpy
    site = _site(source)
    # 超时按方法分级（P1-D8），与 drpy._call 同口径。调用方显式给 timeout
    # 时优先（idj 可播过滤用短超时做 sidecar 内超时，见 hls_race
    # _filter_idj_playable：asyncio.wait_for 只取消等待方不取消 sidecar
    # 线程，超时的 play() 会一直占着串行锁拖垮后续线路）。
    _timeout = timeout if timeout is not None else drpy._METHOD_TIMEOUTS.get(
        method, drpy._DEFAULT_CALL_TIMEOUT)
    key = str(source.get("_script_key") or "")
    t0 = time.monotonic()
    try:
        out = drpy._sidecar.call({
            "engine": "idj",
            "site": site,
            "method": method,
            "args": [arg or {}],
        }, timeout=_timeout)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
        _record_health(key, False, (time.monotonic() - t0) * 1000,
                       str(exc), method)
        raise
    _record_health(key, True, (time.monotonic() - t0) * 1000, "", method)
    return out


def source_key(source: dict) -> str:
    return "idj:" + str(source.get("_script_key") or source.get("id") or "")


def search(source: dict, keyword: str, page: int = 1,
           timeout: float | None = None) -> dict:
    return _call(source, "search", {"keyword": keyword, "page": int(page)},
                 timeout=timeout)


def home(source: dict, timeout: float | None = None) -> dict:
    return _call(source, "home", {}, timeout=timeout)


def category(source: dict, tid: str, page: int = 1, filters=None) -> dict:
    return _call(source, "category",
                 {"id": tid, "page": int(page), "filters": filters or {}})


def detail(source: dict, vod_id: str) -> dict:
    return _call(source, "detail", {"id": vod_id})


def play(source: dict, play_id: str, flag: str = "",
         series_id: str = "", timeout: float | None = None) -> dict:
    # 上游 play() 契约（iDuanJu iOS PluginProviders.swift:690、Android
    # PluginVideo.kt:308）：id=剧集 id、episodeId=分集 id。旧实现把分集
    # id 同时当 id 传，只读 id 的插件（如帝果）会拿错剧集而解不出流。
    return _call(source, "play",
                 {"episodeId": play_id, "id": series_id or play_id,
                  "line": flag}, timeout=timeout)


def shutdown():
    import drpy
    drpy.shutdown()
