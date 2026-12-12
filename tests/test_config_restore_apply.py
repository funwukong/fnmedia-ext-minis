from config_export import apply_restore, export_config, preview_restore


def test_apply_restore_requires_confirmation_and_preserves_token():
    class C:
        def __init__(self): self.v={"max_per_keyword":12,"admin_token":"local"}
        def get(self): return dict(self.v)
        def save(self,p): self.v.update(p)
    c=C(); doc=export_config(c); doc["config"]["max_per_keyword"]=20
    import hashlib,json
    doc["sha256"]=hashlib.sha256(json.dumps(doc["config"],ensure_ascii=False,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    assert apply_restore(c,doc,confirm=False)["reason"]=="confirmation_required"
    out=apply_restore(c,doc,confirm=True)
    assert out["ok"] and c.v["max_per_keyword"]==20 and c.v["admin_token"]=="local"


def test_preview_reports_ignored_keys():
    class C:
        def get(self): return {"a":1}
    doc=export_config(C()); doc["config"]["unknown_secret"]=1
    import hashlib,json
    doc["sha256"]=hashlib.sha256(json.dumps(doc["config"],ensure_ascii=False,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    out=preview_restore(C(),doc)
    assert "unknown_secret" in out["ignored_keys"]


def test_apply_restore_with_real_config(monkeypatch, tmp_path):
    # 3C：恢复测试改用真实 Config 端到端（P2-27）。假 Config 的 save()
    # 返回 None、不做类型归一化、不写盘，真实 save 路径（归一化、写前
    # 备份、ignored_keys 回显）测不到。
    import config as config_mod
    state = tmp_path / "state" / "config.json"
    monkeypatch.setattr(config_mod, "_STATE", state)
    c = config_mod.Config()
    c.save({"hot_limit": 111})
    doc = export_config(c)
    doc["config"]["hot_limit"] = 222
    import hashlib, json
    doc["sha256"] = hashlib.sha256(
        json.dumps(doc["config"], ensure_ascii=False, sort_keys=True,
                   separators=(",", ":")).encode()).hexdigest()
    out = apply_restore(c, doc, confirm=True)
    assert out["ok"]
    assert c.read("hot_limit") == 222
    # 恢复后落盘：重新加载仍是 222，不是内存假象。
    c2 = config_mod.Config()
    assert c2.read("hot_limit") == 222
