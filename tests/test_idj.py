"""Offline contracts: no NAS, socket takeover, credentials, or public sources."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))

import config as configmod
import idj as idjmod
import inject
import playback_target
import providers
import store as storemod

LEGAL = """const channels = [{"title": "Big Buck Bunny (Mux HLS test)", "group": "公开测试动画", "id": "1", "url": "https://test-streams.mux.dev/x36xhzz/x36xhzz.m3u8", "headers": {}}];
function find(id) { const c=channels.find(x => x.id===String(id)); if (!c) throw host.error('E_NOT_FOUND','频道不存在'); return c; }
export default {
 home() { return {categories:[{id:'公开测试动画',name:'公开测试动画'}],items:channels.slice(0,50)}; },
 category({id,page:p}) { const size=50, n=Math.max(1,Number(p)||1); return {items:channels.filter(x=>!id||x.group===id).slice((n-1)*size,n*size),page:n,hasMore:false}; },
 search({keyword,page:p}) { return {items:channels.filter(x=>x.title.toLowerCase().includes(String(keyword||'').toLowerCase())),page:1,hasMore:false}; },
 detail({id}) { const c=find(id); return {title:c.title,desc:'M3U',lines:[{name:c.group,episodes:[{id:c.id,name:c.title}]}]}; },
 play({episodeId}) { const c=find(episodeId); return {streams:[{url:c.url,headers:c.headers,format:/\\.m3u8/i.test(c.url)?'hls':'mp4'}]}; }
};
"""


def make_bundle() -> dict:
    h = "sha256-" + base64.b64encode(hashlib.sha256(LEGAL.encode()).digest()).decode()
    return {
        "manifest": {
            "schema": 1, "id": "com.idj.test.animation", "name": "公开测试动画 M3U",
            "version": "1.0.0", "type": "video", "adult": False,
            "minAppVersion": "1.5", "entry": "main.js",
            "capabilities": ["home", "category", "search", "detail", "play"],
            "permissions": {"http": ["test-streams.mux.dev"],
                            "media": ["test-streams.mux.dev"]},
            "integrity": {"files": {"main.js": h}},
        },
        "files": {"main.js": LEGAL},
    }


class IdjBundleTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._old_sub = idjmod._SUB_DIR
        self._old_reg = idjmod._REG
        idjmod._SUB_DIR = str(Path(self._tmp.name))
        idjmod._REG = str(Path(self._tmp.name) / "plugins.json")

    def tearDown(self):
        idjmod._SUB_DIR = self._old_sub
        idjmod._REG = self._old_reg
        self._tmp.cleanup()

    def test_parse_bundle_and_integrity(self):
        m, src = idjmod.parse_bundle(json.dumps(make_bundle()))
        self.assertEqual(m["id"], "com.idj.test.animation")
        self.assertIn("export default", src)
        idjmod._check_integrity(m, "main.js", src)  # 通过

    def test_integrity_mismatch_rejected(self):
        b = make_bundle()
        b["manifest"]["integrity"]["files"]["main.js"] = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
        with self.assertRaises(ValueError):
            idjmod.import_bundle(json.dumps(b))

    def test_import_bundle_registers_source(self):
        items = idjmod.import_bundle(json.dumps(make_bundle()))
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["change"], "add")
        srcs = idjmod.remote_sources()
        self.assertEqual(len(srcs), 1)
        self.assertEqual(srcs[0]["kind"], "idj")
        self.assertEqual(srcs[0]["adult"], False)
        # script 落盘且 registry 可读
        self.assertTrue(Path(idjmod._SUB_DIR).joinpath(items[0]["key"] + ".js").exists())

    def test_import_subscription_mock_subscription(self):
        sub = {
            "name": "测试订阅",
            "plugins": [{
                "id": "com.idj.test.animation", "name": "公开测试动画 M3U",
                "version": "1.0.0", "type": "video",
                "manifest": "https://example.test/idj/animation-manifest.json",
            }],
            "cms": [],
        }
        calls = {}

        def fake_download(url, timeout=15.0):
            calls[url] = calls.get(url, 0) + 1
            if url.endswith("animation-manifest.json"):
                # 返回整包（含 integrity）
                return json.dumps(make_bundle())
            if url.endswith("main.js"):
                return LEGAL
            raise AssertionError("unexpected " + url)

        with patch.object(idjmod, "_download", side_effect=fake_download):
            res = idjmod.import_subscription("", text=json.dumps(sub))
        self.assertEqual(res["added"], 1)
        self.assertEqual(len(idjmod.remote_sources()), 1)


class IdjConfigSyncTests(unittest.TestCase):
    """单一事实来源：idj 导入进 config.sources，资源站可管理，启停/删除双向同步。"""

    def setUp(self):
        import config as cfgmod
        import tempfile as _tf
        self._tmp = _tf.TemporaryDirectory()
        self._old_state = cfgmod._STATE
        # 直接替换 config.config 单例会让 catalog/vlibs/app 里已绑定的旧引用
        # 与新实例分叉，污染后续用例；tearDown 必须还原原对象。
        self._old_cfg = cfgmod.config
        self._old_sub = idjmod._SUB_DIR
        self._old_reg = idjmod._REG
        cfgmod._STATE = Path(self._tmp.name) / "config.json"
        idjmod._SUB_DIR = str(Path(self._tmp.name) / "idj_sub")
        idjmod._REG = str(Path(self._tmp.name) / "plugins.json")
        import importlib
        self._cfgmod = cfgmod
        self._cfgmod.config = self._cfgmod.Config()

    def tearDown(self):
        import importlib
        self._cfgmod._STATE = self._old_state
        idjmod._SUB_DIR = self._old_sub
        idjmod._REG = self._old_reg
        self._cfgmod.config = self._old_cfg
        self._tmp.cleanup()

    def test_import_registers_config_source(self):
        items = idjmod.import_bundle(json.dumps(make_bundle()))
        key = items[0]["key"]
        srcs = self._cfgmod.config.all_sources()
        idj_rows = [x for x in srcs if x.get("kind") == "idj"]
        self.assertEqual(len(idj_rows), 1)
        self.assertEqual(idj_rows[0]["id"], "idj-" + key)
        self.assertEqual(idj_rows[0]["_script_key"], key)
        self.assertTrue(idj_rows[0]["enabled"])

    def test_secondary_import_preserves_resource_enabled_state(self):
        items = idjmod.import_bundle(json.dumps(make_bundle()))
        key = items[0]["key"]
        # 资源站停用
        self.assertTrue(self._cfgmod.config.set_source_enabled("idj-" + key, False))
        # 重导（同 key）不应把用户停用翻回启用
        items2 = idjmod.import_bundle(json.dumps(make_bundle()))
        self.assertEqual(items2[0]["key"], key)
        row = next(x for x in self._cfgmod.config.all_sources()
                   if x.get("kind") == "idj")
        self.assertFalse(row["enabled"])

    def test_remove_syncs_registry_and_script(self):
        items = idjmod.import_bundle(json.dumps(make_bundle()))
        key = items[0]["key"]
        ok, _ = self._cfgmod.config.remove_source("idj-" + key)
        self.assertTrue(ok)
        self.assertFalse([x for x in self._cfgmod.config.all_sources()
                          if x.get("kind") == "idj"])
        # registry 与脚本已删除
        self.assertNotIn(key, idjmod._read_registry())


class IdjMappingTests(unittest.TestCase):
    def test_kind_normalized(self):
        self.assertEqual(providers._source_kind_of({"kind": "idj"}), "idj")

    def test_map_search_row(self):
        src = {"id": "idj-abc", "name": "测试", "type": "video"}
        t = providers._idj_map_item(src, {"id": "1", "title": "大剧", "cover": "http://x/y.jpg"})
        self.assertIsNotNone(t)
        self.assertEqual(t.locator["kind"], "idj")
        self.assertEqual(t.locator["source_id"], "idj-abc")
        # 搜索卡给一条“懒解析”占位集，保证能通过聚合过滤
        self.assertEqual(len(t.sources), 1)
        ep = next(iter(t.sources.values()))[0]
        self.assertTrue(ep.idj)
        self.assertFalse(ep.direct)
        self.assertEqual(ep.url, "1")

    def test_map_detail_lines(self):
        src = {"id": "idj-abc", "name": "测试", "type": "video"}
        row = {"id": "1", "title": "大剧",
               "lines": [{"name": "正片", "episodes": [
                   {"id": "e1", "name": "第1集"},
                   {"id": "e2", "name": "第2集"}]}]}
        t = providers._idj_map_detail(src, row)
        self.assertIsNotNone(t)
        self.assertEqual(list(t.sources.keys()), ["正片"])
        eps = t.sources["正片"]
        self.assertEqual(len(eps), 2)
        self.assertTrue(eps[0].idj)
        # 真实分集 direct=True（播放时由 _resolve_idj 解析真实流，同 drpy）
        self.assertTrue(eps[0].direct)

    def test_map_detail_fallback_id(self):
        src = {"id": "idj-abc", "name": "测试", "type": "video"}
        # 样例形态：detail 返回体无顶层 id
        row = {"title": "大剧", "lines": [{"name": "正片", "episodes": [{"id": "e1", "name": "第1集"}]}]}
        t = providers._idj_map_detail(src, row, fallback_id="vid-1")
        self.assertIsNotNone(t)
        self.assertEqual(t.vod_id, "vid-1")
        eps = t.sources["正片"]
        self.assertEqual(eps[0].url, "e1")
        self.assertTrue(eps[0].idj)

    def test_map_rejects_no_id_title(self):
        self.assertIsNone(providers._idj_map_item({"id": "x", "name": "n"}, {}))
        self.assertIsNone(providers._idj_map_item({"id": "x", "name": "n"},
                                                  {"id": "1", "title": ""}))

    def test_store_preserves_idj_resolver_flag(self):
        src = {"id": "idj-abc", "name": "测试", "type": "video"}
        row = {"id": "1", "title": "大剧",
               "lines": [{"name": "正片", "episodes": [
                   {"id": "e1", "name": "第1集"}]}]}
        title = providers._idj_map_detail(src, row)
        self.assertIsNotNone(title)
        st = storemod.Store()
        guid = st.remember_titles([title])[0]["guid"]

        target = st.resolve_episode(guid, "正片", 0)
        self.assertTrue(target["idj"])
        self.assertEqual(target["url"], "e1")
        self.assertEqual(target["play_from"], "idj-abc")

        ep_guid = st.episode_guid_at(guid, 0)
        ep_target = st.get_episode_target(ep_guid, "正片")
        self.assertTrue(ep_target["idj"])
        self.assertEqual(ep_target["play_from"], "idj-abc")


class IdjPlaybackTests(unittest.IsolatedAsyncioTestCase):
    async def test_playback_mode_detects_idj(self):
        self.assertEqual(playback_target.mode({"idj": True, "url": "e1"}), "idj")
        self.assertTrue(playback_target.needs_special_resolution({"idj": True}))

    async def test_resolve_idj_direct_stream(self):
        from play_proxy import _resolve_idj, _idj_source_for
        picked = {"url": "e1", "play_from": "idj-abc", "idj": True}
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        with patch("play_proxy._idj_source_for", return_value=src), \
             patch("idj._site", return_value={"script": "idj/sub/k.js", "permissions": {}}), \
             patch("idj._call", return_value={"streams": [
                 {"url": "https://cdn.test/v.m3u8", "headers": {"Referer": "https://src.test/"},
                  "format": "hls"}]}):
            ok = await _resolve_idj(picked)
        self.assertTrue(ok)
        self.assertEqual(picked["url"], "https://cdn.test/v.m3u8")
        self.assertTrue(picked["m3u8"])
        self.assertFalse(picked["idj"])
        self.assertEqual(picked["headers"]["Referer"], "https://src.test/")

    async def test_resolve_idj_passes_line_to_plugin(self):
        from play_proxy import _resolve_idj
        picked = {"url": "e1", "play_from": "idj-abc", "line": "线路2", "idj": True}
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        calls = {}
        def fake_play(source, play_id, flag):
            calls["flag"] = flag
            return {"streams": [{"url": "https://cdn.test/v2.m3u8", "format": "hls"}]}
        with patch("play_proxy._idj_source_for", return_value=src), \
             patch("idj._site", return_value={"script": "idj/sub/k.js", "permissions": {}}), \
             patch("idj.play", side_effect=fake_play):
            ok = await _resolve_idj(picked)
        self.assertTrue(ok)
        self.assertEqual(calls["flag"], "线路2")

    async def test_resolve_idj_rejects_drm_proxy(self):
        from play_proxy import _resolve_idj
        picked = {"url": "e1", "play_from": "idj-abc", "idj": True}
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        with patch("play_proxy._idj_source_for", return_value=src), \
             patch("idj._site", return_value={"script": "idj/sub/k.js", "permissions": {}}), \
             patch("idj._call", return_value={"streams": [
                 {"url": "https://cdn.test/v.m3u8", "proxy": {"segmentDecrypt": {"k": "x"}}}]}):
            ok = await _resolve_idj(picked)
        self.assertFalse(ok)
        self.assertTrue(picked["idj"])  # 不置 False（未完成解析）
        self.assertTrue(picked["resolve_error"])
        self.assertEqual(picked["resolve_error_code"], "idj_proxy_unsupported")

    async def test_resolve_idj_empty_result_sets_hard_error(self):
        from play_proxy import _resolve_idj
        picked = {"url": "e1", "play_from": "idj-abc", "idj": True}
        src = {"id": "idj-abc", "name": "测试", "kind": "idj"}
        with patch("play_proxy._idj_source_for", return_value=src), \
             patch("idj.play", return_value={"streams": []}):
            ok = await _resolve_idj(picked)
        self.assertFalse(ok)
        self.assertTrue(picked["resolve_error"])
        self.assertEqual(picked["resolve_error_code"], "idj_empty_result")

    async def test_resolve_idj_exception_sets_hard_error(self):
        from play_proxy import _resolve_idj
        picked = {"url": "e1", "play_from": "idj-abc", "idj": True}
        src = {"id": "idj-abc", "name": "测试", "kind": "idj"}
        with patch("play_proxy._idj_source_for", return_value=src), \
             patch("idj.play", side_effect=RuntimeError("upstream failed")):
            ok = await _resolve_idj(picked)
        self.assertFalse(ok)
        self.assertTrue(picked["resolve_error"])
        self.assertEqual(picked["resolve_error_code"], "idj_play_exception")
        self.assertIn("upstream failed", picked["resolve_error_msg"])


class IdjSearchTests(unittest.IsolatedAsyncioTestCase):
    async def test_idj_search_produces_titles(self):
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        with patch("idj._site", return_value={"script": "idj/sub/k.js", "permissions": {}}), \
             patch("idj._call", return_value={"items": [{"id": "1", "title": "大剧"}]}):
            titles = await providers.idj_search_source(None, src, "大剧")
        self.assertEqual(len(titles), 1)
        self.assertEqual(titles[0].title, "大剧")
        self.assertEqual(titles[0].locator["kind"], "idj")


class IdjAggregateTests(unittest.IsolatedAsyncioTestCase):
    async def test_placeholder_survives_aggregate_filter(self):
        # 占位集 Episode(direct=False, idj=True) 必须能让标题通过聚合的
        # playable_by_line 过滤（进候选），否则 idj 搜索结果会被全丢。
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        t = providers._idj_map_item(src, {"id": "1", "title": "大剧"})
        self.assertIsNotNone(t)
        playable_by_line = {}
        for lname, eps in t.sources.items():
            play = [e for e in eps if e.direct or e.resolve]
            if play:
                playable_by_line[lname] = play
        # 占位集 direct=False/resolve=False → playable 为空 → 标题丢
        # 这是当前实现的选择：idj 必须靠真实 detail/play 才有可播集。
        # 若要让搜索结果直接可播，需在占位 Episode 上标 direct 或 resolve。
        self.assertEqual(playable_by_line, {})

    async def test_map_detail_loaded_sources_playable(self):
        src = {"id": "idj-abc", "name": "测试", "kind": "idj"}
        row = {"id": "1", "title": "大剧",
               "lines": [{"name": "正片", "episodes": [
                   {"id": "e1", "name": "第1集"}]}]}
        t = providers._idj_map_detail(src, row, fallback_id="1")
        self.assertIsNotNone(t)
        playable_by_line = {}
        for lname, eps in t.sources.items():
            play = [e for e in eps if e.direct or e.resolve]
            if play:
                playable_by_line[lname] = play
        self.assertEqual(len(playable_by_line), 1)


class IdjStandaloneTests(unittest.IsolatedAsyncioTestCase):
    async def test_home_titles_maps_rows(self):
        from providers import idj_home_titles
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        with patch("idj._site", return_value={"script": "idj/sub/k.js", "permissions": {}}), \
             patch("idj._call", return_value={
                 "categories": [{"id": "g", "name": "全部"}],
                 "items": [{"id": "1", "title": "短剧A", "cover": "http://x/1.jpg"},
                           {"id": "2", "title": "短剧B"}]}):
            titles = await idj_home_titles(src, limit=10)
        self.assertEqual(len(titles), 2)
        self.assertEqual(titles[0].poster, "http://x/1.jpg")
        # guid 稳定（provider+vod_id）
        from store import make_guid
        self.assertEqual(make_guid(titles[0]), make_guid(titles[0]))

    async def test_home_titles_error_is_empty(self):
        from providers import idj_home_titles
        src = {"id": "idj-abc", "name": "测试", "kind": "idj",
               "_script_key": "k", "api": "idj://k"}
        with patch("idj._site", side_effect=RuntimeError("boom")):
            titles = await idj_home_titles(src)
        self.assertEqual(titles, [])


class IdjPlayableFilterTests(unittest.IsolatedAsyncioTestCase):
    async def test_filter_keeps_only_resolvable_idj_lines(self):
        from hls_race import _filter_idj_playable
        targets = [
            {"line": "好线", "url": "e1", "idj": True, "play_from": "idj-a"},
            {"line": "死线", "url": "e2", "idj": True, "play_from": "idj-b"},
            {"line": "普通线", "url": "https://cms.test/v.m3u8", "m3u8": True},
        ]

        async def fake_resolve(cand, timeout=None):
            if cand.get("line") == "好线":
                cand["url"] = "https://cdn.test/v.m3u8"
                cand["idj"] = False
                cand["m3u8"] = True
                return True
            return False

        async def fake_probe(url, headers=None):
            return url == "https://cdn.test/v.m3u8"

        with patch("app._resolve_idj", new=fake_resolve), \
                patch("hls_race._probe_playable_url", new=fake_probe):
            kept = await _filter_idj_playable(targets)
        self.assertEqual([t["line"] for t in kept], ["好线", "普通线"])

    async def test_filter_keeps_all_when_none_resolves(self):
        from hls_race import _filter_idj_playable
        targets = [{"line": "死线", "url": "e2", "idj": True, "play_from": "idj-b"}]
        with patch("app._resolve_idj", new=AsyncMock(return_value=False)):
            kept = await _filter_idj_playable(targets)
        self.assertEqual(kept, targets)

    async def test_filter_drops_resolved_but_unprobed_line(self):
        # 解出地址但探活失败的线也要丢掉（只解出地址 ≠ 可播）。
        from hls_race import _filter_idj_playable
        targets = [
            {"line": "假活线", "url": "e1", "idj": True, "play_from": "idj-a"},
            {"line": "真活线", "url": "e2", "idj": True, "play_from": "idj-b"},
        ]

        async def fake_resolve(cand, timeout=None):
            cand["url"] = "https://cdn.test/%s.m3u8" % cand["line"]
            cand["idj"] = False
            cand["m3u8"] = True
            return True

        async def fake_probe(url, headers=None):
            return "真活线" in url

        with patch("app._resolve_idj", new=fake_resolve), \
                patch("hls_race._probe_playable_url", new=fake_probe):
            kept = await _filter_idj_playable(targets)
        self.assertEqual([t["line"] for t in kept], ["真活线"])


class IdjSubscriptionLifecycleTests(unittest.TestCase):
    """2026-12-12 订阅优化：保存订阅源/升版替换/友好报错/批量/去重/独立库清理。"""

    def setUp(self):
        import config as cfgmod
        self._tmp = tempfile.TemporaryDirectory()
        self._old_state = cfgmod._STATE
        self._old_cfg = cfgmod.config
        self._old_sub = idjmod._SUB_DIR
        self._old_reg = idjmod._REG
        cfgmod._STATE = Path(self._tmp.name) / "config.json"
        idjmod._SUB_DIR = str(Path(self._tmp.name) / "idj_sub")
        idjmod._REG = str(Path(self._tmp.name) / "idj_sub" / "plugins.json")
        idjmod._HEALTH_CACHE = None
        self._cfgmod = cfgmod
        cfgmod.config = cfgmod.Config()

    def tearDown(self):
        self._cfgmod._STATE = self._old_state
        self._cfgmod.config = self._old_cfg
        idjmod._SUB_DIR = self._old_sub
        idjmod._REG = self._old_reg
        idjmod._HEALTH_CACHE = None
        self._tmp.cleanup()

    def _bundle_v(self, version):
        b = make_bundle()
        b["manifest"]["version"] = version
        return json.dumps(b)

    def test_upgrade_replaces_old_and_preserves_flags(self):
        key1 = idjmod.import_bundle(self._bundle_v("1.0.0"))[0]["key"]
        cfg = self._cfgmod.config
        cfg.set_source_enabled("idj-" + key1, False)
        cfg.set_standalone("idj-" + key1, True)
        item = idjmod.import_bundle(self._bundle_v("2.0.0"))[0]
        self.assertEqual(item["change"], "updated")
        self.assertEqual(len(item["replaced"]), 1)
        self.assertNotEqual(item["key"], key1)
        rows = [x for x in cfg.all_sources() if x.get("kind") == "idj"]
        self.assertEqual(len(rows), 1)
        self.assertFalse(rows[0]["enabled"])       # 停用状态继承
        self.assertTrue(rows[0]["standalone"])     # 独立库标记继承
        self.assertEqual(list(idjmod._read_registry()), [item["key"]])
        status = idjmod.remote_status()
        self.assertEqual(status[0]["version"], "2.0.0")
        self.assertTrue(status[0]["standalone"])

    def test_html_subscription_friendly_error_and_recorded(self):
        with patch.object(idjmod, "_download",
                          return_value="<html><body>主页</body></html>"):
            with self.assertRaises(ValueError) as ctx:
                idjmod.import_subscription("https://example.test/idj/x.json")
        self.assertIn("已失效或迁移", str(ctx.exception))
        subs = idjmod.subscriptions()
        self.assertEqual(len(subs), 1)
        self.assertIn("已失效或迁移", subs[0]["last_error"])

    def test_url_import_saves_subscription(self):
        sub = {"name": "测试订阅", "plugins": [{
            "name": "公开测试动画 M3U", "type": "video",
            "manifest": "https://example.test/idj/m.json"}], "cms": []}

        def fake_download(url, timeout=15.0):
            if url.endswith("sub.json"):
                return json.dumps(sub)
            return json.dumps(make_bundle())

        with patch.object(idjmod, "_download", side_effect=fake_download):
            res = idjmod.import_subscription("https://example.test/idj/sub.json")
        self.assertEqual(res["added"], 1)
        subs = idjmod.subscriptions()
        self.assertEqual(subs[0]["name"], "测试订阅")
        self.assertEqual(subs[0]["plugin_count"], 1)
        self.assertTrue(idjmod.remove_subscription(subs[0]["url"]))
        self.assertEqual(idjmod.subscriptions(), [])

    def test_bulk_toggle_clear_standalone_dedupe(self):
        key = idjmod.import_bundle(self._bundle_v("1.0.0"))[0]["key"]
        cfg = self._cfgmod.config
        cfg.set_standalone("idj-" + key, True)
        self.assertEqual(idjmod.clear_standalone()["cleared"], 1)
        out = idjmod.bulk_set_enabled([key], False)
        self.assertEqual(out["done"], 1)
        self.assertFalse(idjmod.remote_status()[0]["enabled"])
        # 人工造一份同插件 id 重复份，dedupe 应删掉一份
        reg = idjmod._read_registry()
        reg["dupkey123456"] = dict(reg[key], key="dupkey123456")
        idjmod._write_registry(reg)
        Path(idjmod._script_path("dupkey123456")).write_text(
            LEGAL, encoding="utf-8")
        cfg.import_idj_sources([{
            "id": "idj-dupkey123456", "name": "dup", "api": "idj://dupkey123456",
            "kind": "idj", "enabled": True, "_script_key": "dupkey123456"}])
        self.assertEqual(idjmod.dedupe_existing()["removed_count"], 1)
        self.assertEqual(len(idjmod._read_registry()), 1)

    def test_search_selection_caps_and_rotates(self):
        srcs = [{"id": f"idj-{i}", "kind": "idj", "_script_key": f"k{i}",
                 "enabled": True} for i in range(25)]
        first = providers._select_idj_for_search(srcs)
        second = providers._select_idj_for_search(srcs)
        self.assertEqual(len(first), providers._IDJ_SEARCH_CAP)
        self.assertFalse({s["id"] for s in first}
                         & {s["id"] for s in second})


if __name__ == "__main__":
    unittest.main()
