"""红果剧场内嵌引擎：字段映射 / 内嵌-外置判定 / 缓存上限（纯函数，无网络）。

引擎子进程与真实红果接口不在单测范围（需 NAS Node + 真机验证）；
这里锁住 Python 侧契约：hongguo-web 条目字段 -> 内部 rec、
hgdj_url 空/旧默认=内嵌、自定义=外置、缓存上限读取与夹取。
"""
import hgdj
import hongguo_engine


def test_lib_name_is_hongguo_theater():
    assert hgdj.HGDJ_LIB_NAME == "红果剧场"


def test_raw_rec_maps_hongguo_web_item():
    raw = {
        "series_id": "12345",
        "title": "测试短剧",
        "cover": "https://example.com/c.jpg",
        "abstract": "简介文本",
        "tags": ["逆袭", "都市"],
        "episode_cnt": 80,
        "vid": "v1",
    }
    rec = hgdj._raw_rec(raw)
    assert rec["title"] == "测试短剧"
    assert rec["pic"] == "https://example.com/c.jpg"
    assert rec["pic_cms"] == "https://example.com/c.jpg"
    assert rec["overview"] == "简介文本"
    assert rec["tags"] == ["逆袭", "都市"]
    assert rec["episode_cnt"] == 80
    assert rec["hgdj_sid"] == "12345"
    assert len(rec["eps"]) == 80
    assert rec["eps"][0] == {"name": "第1集", "hgdj_ep": 1}
    assert rec["guid"] == hgdj.hgdj_guid_of("12345")


def test_raw_rec_clamps_episode_cnt():
    rec = hgdj._raw_rec({"series_id": "1", "title": "x", "episode_cnt": 99999})
    assert rec["episode_cnt"] == 1000
    rec = hgdj._raw_rec({"series_id": "1", "title": "x", "episode_cnt": "bad"})
    assert rec["episode_cnt"] == 0
    assert rec["eps"] == []


def _cfg_with(monkeypatch, values):
    monkeypatch.setattr(
        hgdj.config, "read",
        lambda k, d=None: values.get(k, d))
    hgdj.invalidate_config_cache()
    return hgdj._cfg()


def test_cfg_empty_url_is_embedded(monkeypatch):
    on, base, embedded = _cfg_with(
        monkeypatch, {"hgdj_enabled": True, "hgdj_url": ""})
    assert on is True
    assert embedded is True
    assert base == hongguo_engine.BASE_URL


def test_cfg_legacy_url_is_embedded(monkeypatch):
    _on, base, embedded = _cfg_with(
        monkeypatch,
        {"hgdj_enabled": True, "hgdj_url": "http://127.0.0.1:18098"})
    assert embedded is True
    assert base == hongguo_engine.BASE_URL


def test_cfg_custom_url_is_external(monkeypatch):
    _on, base, embedded = _cfg_with(
        monkeypatch,
        {"hgdj_enabled": True, "hgdj_url": "http://192.168.1.20:8000/"})
    assert embedded is False
    assert base == "http://192.168.1.20:8000"


def test_cache_max_mb_default_and_parse(monkeypatch):
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: d)
    assert hongguo_engine.cache_max_mb() == 2048
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: "512")
    assert hongguo_engine.cache_max_mb() == 512
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: "bad")
    assert hongguo_engine.cache_max_mb() == 2048
    monkeypatch.setattr(
        hongguo_engine.config, "read", lambda k, d=None: -5)
    assert hongguo_engine.cache_max_mb() == 0


def test_engine_status_shape():
    st = hongguo_engine.status()
    for key in ("running", "pid", "port", "node",
                "cache_bytes", "cache_files", "cache_max_mb", "last_error"):
        assert key in st
    assert st["port"] == 18099
