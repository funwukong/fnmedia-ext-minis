"""Redacted configuration export helpers."""
from __future__ import annotations

import copy
import hashlib
import json
import logging
import time
from urllib.parse import urlsplit, urlunsplit

_log = logging.getLogger("fnmedia.config_export")

RESTORE_KEYS = {
    "max_per_keyword", "filter_junk", "junk_keywords", "online_first",
    "hot_library_enabled", "hot_library_title", "hot_limit", "hot_per_source",
    "hot_pages_per_source", "hot_refresh_interval", "catalog_library_enabled",
    "t4_library_enabled", "welfare_library_enabled", "source_priority",
    "prefer_quality_source", "auto_best_source", "line_fastest", "line_fastest_max",
    "line_fastest_timeout", "line_fastest_prefer", "line_autofail", "fixed_line_direct",
    "linepredict_zero_race", "mid_playback_switch",
    "browse_probe", "poster_speed_badge", "skip_intro_enabled", "skip_intro_seconds",
    "skip_outro_enabled", "skip_outro_seconds", "main_ready_budget", "folder_bind_wait",
    "prewarm_mode", "pan_cache_cleanup_enabled", "pan_cache_ttl_hours",
    "pan_cache_ttl_days", "pansou_enabled", "pansou_url", "pansou_cloud_types",
    "pansou_src", "pansou_timeout", "pansou_limit", "update_proxy", "tmdb_enabled", "tmdb_language", "tmdb_timeout",
    "seg_direct_enabled", "seg_direct_hosts",
    "cache_budget_profile", "agg_cache_mb", "playlist_cache_mb",
    "hls_reg_cache_mb", "poster_cache_mb", "poster_disk_cache_mb",
    "poster_mirror_hosts", "source_sort_mode", "playlist_ttl_vod",
    "playlist_ttl_live", "auto_cache_clear_enabled", "auto_cache_clear_hours",
    "source_user_order", "pan_lib_enabled",
    "extension_enabled",
    "sources", "removed_ids",
    # 注意：与 admin_api.ext_set_config 的 allowed 集对齐（P1-B6），
    # 备份能恢复的 = 管理页能改的 + sources/removed_ids。
    # "standalone_sources" 已删：它不是 DEFAULTS 键也不是顶层配置键，
    # save() 会丢弃它，校验 all(k in new) 时抛错、整单回滚（幽灵键）。
}

SENSITIVE_KEYS = {
    "admin_token", "admin_token_previous", "password", "cookie", "cookies",
    "token", "refresh_token", "client_secret", "client_id", "api_key",
    "apikey", "secret", "authorization", "access_token", "user_cookie",
}


def redact(value):
    if isinstance(value, dict):
        return {k: "<REDACTED>" if _is_sensitive_key(k)
                else redact(v) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v) for v in value]
    if isinstance(value, str) and "@" in value:
        try:
            p = urlsplit(value)
            if p.username is not None or p.password is not None:
                host = p.hostname or ""
                if p.port:
                    host += f":{p.port}"
                return urlunsplit((p.scheme, "<REDACTED>@" + host,
                                   p.path, p.query, p.fragment))
        except ValueError:
            pass
    return copy.deepcopy(value)


def _canonical(config: dict) -> str:
    return json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def export_config(config_obj) -> dict:
    raw = config_obj.get()
    clean = redact(raw)
    blob = _canonical(clean)
    doc = {"schema": 1, "exported_at": int(time.time()),
           "sha256": hashlib.sha256(blob.encode()).hexdigest(),
           "config": clean}
    # idj 插件脚本正文不放进 config（体积/二进制），作为顶层附件随包导出，
    # 否则跨设备恢复后 idj://key 只有空壳。
    try:
        import idj  # 公开构建会剥离该模块，ImportError 时跳过
        rows = [s for s in (raw.get("sources") or [])
                if isinstance(s, dict) and str(s.get("kind") or "") == "idj"]
        if rows:
            _rows, scripts = idj.export_payload(rows)
            if scripts:
                doc["idj_scripts"] = scripts
    except Exception:  # noqa: BLE001
        _log.debug("export idj scripts failed", exc_info=True)
    return doc


def preview_restore(config_obj, document: dict) -> dict:
    if not isinstance(document, dict):
        return {"ok": False, "reason": "invalid_config"}
    if document.get("schema") != 1:
        # 源导出文件（version:3）与配置导出（schema:1）是两种格式，
        # 拿源导出文件做配置恢复会失败，给明确提示（P1-B8）。
        if "version" in document and "sources" in document:
            return {"ok": False, "reason": "source_export_not_config",
                    "hint": "这是源导出文件，请走导入接口"}
        return {"ok": False, "reason": "unsupported_schema"}
    incoming = document.get("config")
    if not isinstance(incoming, dict):
        return {"ok": False, "reason": "invalid_config"}
    expected = hashlib.sha256(_canonical(incoming).encode()).hexdigest()
    if document.get("sha256") != expected:
        return {"ok": False, "reason": "hash_mismatch"}
    current = redact(config_obj.get())
    allowed = {k: v for k, v in incoming.items() if k in RESTORE_KEYS}
    # changed_keys 只在白名单键集内算（P1-B7）：current 有 105 键、allowed
    # 只有恢复白名单键，拿并集算会把 59 个不在白名单的键恒算“变更”。
    changed = sorted(k for k in allowed
                     if current.get(k) != allowed.get(k))
    sensitive = sum(1 for v in incoming.values() if v == "<REDACTED>")
    preview = {"ok": True, "schema": 1, "hash_valid": True,
               "changed_keys": changed, "changed_count": len(changed),
               "ignored_keys": sorted(set(incoming) - RESTORE_KEYS),
               "redacted_fields": sensitive, "apply": False}
    # sources 做逐源脱敏合并（P1-B7）：含脱敏字段时不再整键剔除，
    # 否则 apply_restore 的逐源合并分支走不到，sources 整表未恢复还无报错。
    preview["plan"] = {k: v for k, v in allowed.items()
                       if k == "sources" or not _contains_redacted(v)}
    return preview


def _contains_redacted(value) -> bool:
    if value == "<REDACTED>":
        return True
    if isinstance(value, dict):
        return any(_contains_redacted(v) for v in value.values())
    if isinstance(value, list):
        return any(_contains_redacted(v) for v in value)
    return False


def apply_restore(config_obj, document: dict, *, confirm: bool) -> dict:
    if confirm is not True:
        return {"ok": False, "reason": "confirmation_required"}
    preview = preview_restore(config_obj, document)
    if not preview.get("ok"):
        return preview
    plan = preview.get("plan") or {}
    # Preserve current secret-bearing values inside nested sources; redacted
    # placeholders never overwrite local credentials.
    current = config_obj.get()
    if isinstance(plan.get("sources"), list):
        current_by_id = {s.get("id"): s for s in current.get("sources", []) if isinstance(s, dict)}
        merged = []
        for source in plan["sources"]:
            if not isinstance(source, dict):
                continue
            item = dict(source)
            old = current_by_id.get(item.get("id"), {})
            for key, value in old.items():
                incoming = item.get(key)
                if _is_sensitive_key(key):
                    # 敏感键：缺失或占位符时用当前值，真实值才用备份值。
                    # 原先的 setdefault 在键已存在（占位符）时不生效，
                    # "<REDACTED>" 会被原样落盘（P1-B7）。
                    if incoming is None or "<REDACTED>" in str(incoming):
                        item[key] = value
                elif isinstance(incoming, str) and "<REDACTED>" in incoming:
                    # 非敏感键但值被脱敏（如 api 里的 user:pass@host）：
                    # 占位符不能落盘，用当前值。
                    item[key] = value
            merged.append(item)
        plan["sources"] = merged
    if not plan:
        return {"ok": True, "applied": [], "sensitive_preserved": True}
    old_config = current
    try:
        config_obj.save(plan)
        new = config_obj.get()
        if not isinstance(new, dict) or not all(k in new for k in plan):
            raise ValueError("restored config validation failed")
    except Exception:
        _log.exception("config restore apply failed; rolling back")
        config_obj.save(old_config)
        return {"ok": False, "reason": "apply_failed_rolled_back"}
    restored_scripts = 0
    scripts = document.get("idj_scripts")
    if isinstance(scripts, dict) and scripts:
        try:
            import idj
            rows = [s for s in (plan.get("sources") or [])
                    if isinstance(s, dict) and str(s.get("kind") or "") == "idj"]
            restored_scripts = idj.import_payload(rows, scripts)
        except Exception:  # noqa: BLE001
            _log.debug("restore idj scripts failed", exc_info=True)
    return {"ok": True, "applied": sorted(plan),
            "sensitive_preserved": True, "idj_scripts": restored_scripts}


def _is_sensitive_key(key: str) -> bool:
    """敏感键判定（P2-9）：原先精确匹配，漏掉带前后缀的变体
    （如 admin_token_created_at、my_api_key、token_expiry）。
    现精确匹配 + 子串/后缀匹配：键名含任一敏感词即脱敏。"""
    k = str(key).lower()
    if k in SENSITIVE_KEYS:
        return True
    return any(s in k for s in SENSITIVE_KEYS)
