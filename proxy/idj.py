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
from pathlib import Path

import httpx

from fnlog import get_logger as _get_logger

_log = _get_logger("idj")

_ASSET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "drpy")
_SUB_DIR = os.path.join(_ASSET, "idj", "sub")
_REG = os.path.join(_SUB_DIR, "plugins.json")


def _read_registry() -> dict:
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


def _script_path(key: str) -> str:
    return os.path.join(_SUB_DIR, key + ".js")


def _sha256_b64(data: bytes) -> str:
    return "sha256-" + base64.b64encode(hashlib.sha256(data).digest()).decode()


def _plugin_id(manifest: dict) -> str:
    pid = str(manifest.get("id") or "").strip()
    if pid:
        return pid
    n = str(manifest.get("name") or "idj")
    return "idj-" + hashlib.md5(n.encode()).hexdigest()[:10]


def _check_integrity(manifest: dict, entry: str, source: str) -> None:
    """manifest.integrity.files[entry] = sha256-<base64>；缺声明则跳过比对。"""
    integ = (manifest.get("integrity") or {}).get("files") or {}
    declared = integ.get(entry)
    if not declared:
        return
    actual = _sha256_b64(source.encode("utf-8"))
    if declared != actual:
        raise ValueError(f"插件校验失败：{entry} 的哈希与 manifest 声明不一致")


def _site_for(manifest: dict, entry_source: str, key: str) -> dict:
    """manifest + 入口源码 → sidecar site dict。"""
    entry = str(manifest.get("entry") or "main.js")
    _check_integrity(manifest, entry, entry_source)
    perms = manifest.get("permissions") or {}
    pid = _plugin_id(manifest)
    return {
        "id": pid,
        "name": str(manifest.get("name") or pid),
        "engine": "idj",
        "script": f"idj/sub/{key}.js",
        "entry": entry,
        "permissions": {
            "http": [str(x) for x in (perms.get("http") or [])],
            "media": [str(x) for x in (perms.get("media") or [])],
        },
        "settings": manifest.get("settings") or {},
        "type": str(manifest.get("type") or "video"),
        "adult": bool(manifest.get("adult", False)),
    }


def _download(url: str, timeout: float = 15.0) -> str:
    """拉取订阅/manifest/入口 JS。"""
    with httpx.Client(timeout=timeout, follow_redirects=True,
                      headers={"User-Agent": "fnmedia-ext/1.2.17"}) as c:
        r = c.get(url)
        r.raise_for_status()
        return r.text


def parse_bundle(text: str) -> tuple[dict, str]:
    """.idjplugin 整包（JSON {manifest, files:{entry: src}}）→ (manifest, source)。"""
    obj = json.loads(text)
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
    _check_integrity(manifest, str(manifest.get("entry") or "main.js"), source)
    key = hashlib.sha1(
        (str(manifest.get("id") or "") + "|" + str(manifest.get("version") or "") +
         "|" + _entry_md5(manifest, source)).encode()).hexdigest()[:14]
    spath = _script_path(key)
    Path(_SUB_DIR).mkdir(parents=True, exist_ok=True)
    Path(spath).write_text(source, encoding="utf-8")
    site = _site_for(manifest, source, key)
    disp = name or str(manifest.get("name") or site["id"])
    if key in reg:
        reg[key].update({"name": disp, "script": f"idj/sub/{key}.js",
                         "site": site, "enabled": bool(reg[key].get("enabled", True))})
        en = reg[key]["enabled"]
        change = "updated"
    else:
        reg[key] = {"key": key, "name": disp, "script": f"idj/sub/{key}.js",
                    "site": site, "enabled": True}
        en = True
        change = action
    # 同步到 config.sources（kind=idj，保留 _script_key 关联）
    _register_in_config(site, key, disp, en)
    return {"key": key, "name": disp, "enabled": en, "change": change}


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
    return out


def import_subscription(url: str, *, text: str | None = None) -> dict:
    """导入 idj 插件订阅。

    支持三类输入：
      - 订阅 JSON（{name, plugins:[{manifest: 绝对|相对}, ...] , cms:[]}）
      - .idjplugin 整包（JSON {manifest, files}）
    相对 manifest 解析到订阅地址同目录；manifest 的 entry 脚本拉同目录 <entry>
    （不存在的先试 <entry>.idjplugin）。
    """
    body = text if text is not None else _download(url)
    base = url.rpartition("/")[0] if url and "/" in url else ""
    obj = json.loads(body)
    if not isinstance(obj, dict):
        raise ValueError("订阅 JSON 顶层必须是对象")
    if "plugins" not in obj and "manifest" in obj and "files" in obj:
        items = import_bundle(body)
        return {"added": sum(1 for x in items if x["change"] == "add"),
                "updated": sum(1 for x in items if x["change"] == "updated"),
                "items": items, "errors": []}
    if "plugins" not in obj:
        raise ValueError("订阅缺少 plugins 数组（或不是 .idjplugin 整包）")

    reg = _read_registry()
    out, errors = [], []
    for p in obj.get("plugins") or []:
        if not isinstance(p, dict):
            continue
        pname = str(p.get("name") or "").strip()
        try:
            murl = str(p.get("manifest") or "").strip()
            if murl.startswith(("http://", "https://")):
                mtext = _download(murl)
                mbase = murl.rpartition("/")[0]
            elif murl.startswith(("file://", "/")) or (base and murl):
                mt = (base + "/" + murl.lstrip("/")) if base else murl
                mtext = _download(mt)
                mbase = base
            else:
                raise ValueError("manifest 地址无效")
            manifest, source = _fetch_manifest_entry(mtext, mbase)
            r = _install(pname, manifest, source, reg, action="add")
            out.append(r)
        except Exception as exc:
            _log.warning("idj 订阅项失败 name=%s err=%s", pname, exc)
            errors.append({"name": pname, "error": str(exc)[:120]})
    _write_registry(reg)
    return {"added": sum(1 for r in out if r["change"] == "add"),
            "updated": sum(1 for r in out if r["change"] == "updated"),
            "items": out, "errors": errors}


def _fetch_manifest_entry(mtext: str, base: str) -> tuple[dict, str]:
    """从 manifest 文本取入口源码（整包优先，其次同目录 entry/entry.idjplugin）。"""
    obj = json.loads(mtext)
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
    try:
        from config import config as _cfg
        cfg_en = {str(x.get("id")): bool(x.get("enabled"))
                  for x in _cfg.all_sources() if str(x.get("kind") or "") == "idj"}
    except (ImportError, OSError, RuntimeError):
        cfg_en = {}
    out = []
    for key, r in reg.items():
        spath = _script_path(key)
        site = r.get("site") or {}
        out.append({
            "key": key,
            "id": "idj-" + key,
            "name": r.get("name", key),
            "type": site.get("type", "video"),
            "adult": bool(site.get("adult")),
            "enabled": cfg_en.get("idj-" + key, bool(r.get("enabled"))),
            "script_ready": os.path.exists(spath) and os.path.getsize(spath) > 0,
            "script": r.get("script", ""),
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
        pass
    # 同步移除 config.sources 里的 idj 源
    try:
        from config import config as _cfg
        _cfg.remove_source(f"idj-{key}")
    except (ImportError, OSError, RuntimeError):
        _log.debug("remove_remote config sync failed", exc_info=True)
    return True


def _site(source: dict) -> dict:
    """providers source → sidecar site（脚本就绪性检查）。"""
    key = source.get("_script_key") or ""
    r = _read_registry().get(key) or {}
    site = dict(r.get("site") or {})
    site.setdefault("script", f"idj/sub/{key}.js")
    site.setdefault("permissions", {})
    spath = _script_path(key)
    if not os.path.exists(spath):
        raise RuntimeError(f"idj 插件脚本缺失 {spath}")
    return site


def _call(source: dict, method: str, arg: dict | None = None):
    import drpy
    site = _site(source)
    return drpy._sidecar.call({
        "engine": "idj",
        "site": site,
        "method": method,
        "args": [arg or {}],
    })


def source_key(source: dict) -> str:
    return "idj:" + str(source.get("_script_key") or source.get("id") or "")


def search(source: dict, keyword: str, page: int = 1) -> dict:
    return _call(source, "search", {"keyword": keyword, "page": int(page)})


def home(source: dict) -> dict:
    return _call(source, "home", {})


def category(source: dict, tid: str, page: int = 1, filters=None) -> dict:
    return _call(source, "category",
                 {"id": tid, "page": int(page), "filters": filters or {}})


def detail(source: dict, vod_id: str) -> dict:
    return _call(source, "detail", {"id": vod_id})


def play(source: dict, play_id: str, flag: str = "") -> dict:
    return _call(source, "play",
                 {"episodeId": play_id, "id": play_id, "line": flag})


def shutdown():
    import drpy
    drpy.shutdown()
