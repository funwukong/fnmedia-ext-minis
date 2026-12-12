from __future__ import annotations

import json
from pathlib import Path


def read_raw(state: Path, restore_backup):
    try:
        raw = json.loads(state.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("config root is not an object")
        return raw, False, False
    except FileNotFoundError:
        return {}, True, False
    except Exception:
        raw = restore_backup() or {}
        return raw, False, bool(raw)


def merge_sources(defaults, saved, removed, normalize, retired_id):
    saved_by_id = {s.get("id"): s for s in (saved or [])
                   if isinstance(s, dict) and s.get("id") != retired_id}
    merged = []
    builtin_ids = {s.get("id") for s in defaults}
    for source in defaults:
        if source.get("id") in removed:
            continue
        merged.append(normalize(source, builtin=True,
                                override=saved_by_id.get(source.get("id"), {})))
    merged_ids = {s.get("id") for s in merged}
    for sid, source in saved_by_id.items():
        if sid in builtin_ids or sid in removed or sid in merged_ids:
            continue
        merged.append(normalize(source, builtin=bool(source.get("builtin")),
                                override=source))
        merged_ids.add(sid)
    return merged


def migrate_versions(cfg: dict, raw: dict, *, stored_version: int | None,
                      version_known: bool, version_missing: bool,
                      current_version: int, log) -> dict:
    migrated = False
    acl_migrated = False
    version_normalized = False
    if not version_known:
        log.warning("config_version unparsable (%r), skipping migrations; normalizing to %d",
                    raw.get("config_version"), current_version)
        cfg["config_version"] = current_version
        migrated = version_normalized = True
    elif stored_version > current_version:
        log.warning("config_version %d is newer than supported %d; skipping migration",
                    stored_version, current_version)
    else:
        cur = stored_version
        if cur < 2:
            cfg["acl_default_visible"] = False
            cfg["acl_default_online"] = False
            # 该值是迁移自动翻出来的，非用户显式选择（P1-B2）。
            cfg["acl_v2_auto"] = True
            cfg["config_version"] = 2
            cur = 2; migrated = acl_migrated = True
            log.info("config migration v1->v2: fail-closed defaults")
        if cur < 3:
            # 只翻转“从未被用户显式改过”的值：acl_v2_auto 为 False 表示
            # 用户在管理页改过这两项，不再翻（P1-B2）。键缺失时按 True
            # 处理（旧 v2 配置无该标记，沿用旧行为翻回 True）。
            if cfg.get("acl_v2_auto", True):
                cfg["acl_default_visible"] = True
                cfg["acl_default_online"] = True
            cfg["acl_v2_auto"] = False
            cfg["config_version"] = 3
            migrated = acl_migrated = True
            log.info("config migration v2->v3: fail-open defaults")
        else:
            log.info("config migration skipped: stored version %d is current", stored_version)
    keys = []
    if migrated:
        keys.extend(("hot_limit", "hot_per_source", "hot_pages_per_source"))
    if acl_migrated:
        keys.extend(("acl_default_visible", "acl_default_online", "acl_v2_auto",
                     "config_version"))
    if version_normalized:
        keys.append("config_version")
    if keys:
        raw.update({key: cfg[key] for key in dict.fromkeys(keys) if key in cfg})
    return {"migrated": migrated, "acl_migrated": acl_migrated,
            "version_normalized": version_normalized}


def maintain_admin_token(cfg: dict, *, now: int, new_token, log) -> bool:
    """Ensure current token metadata; return whether a persist is needed."""
    changed = False
    if not cfg.get("admin_token"):
        token = new_token()
        cfg["admin_token"] = token
        cfg["admin_token_created_at"] = now
        # 首次生成即记入服务日志（仅显示一次）：owner 凭它首次登录管理页，
        # 登录后可在管理页轮换。日志只在 NAS 本地，读取权限等同于读
        # state/config.json 的 admin_token 字段，不扩大信任边界。
        log.warning("admin_token generated (first install, shown once): %s — "
                    "请妥善保存，用于管理页登录；登录后可在管理页轮换",
                    token)
        return True
    if not cfg.get("admin_token_created_at"):
        cfg["admin_token_created_at"] = now
        changed = True
    expiry = cfg.get("admin_token_previous_expires_at") or 0
    if cfg.get("admin_token_previous") and expiry and int(expiry) <= now:
        cfg["admin_token_previous"] = ""
        cfg["admin_token_previous_expires_at"] = 0
        changed = True
    return changed
