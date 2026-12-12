# AGENTS.md · fnmedia-ext 工程说明

> 本文件是给后续接手者（人或 AI）的仓库级说明：讲清楚「这是什么、代码怎么跑、改动要遵守什么、坑在哪」。
> 内容基于对当前工作副本的通读与实测。版本号以仓库根 `VERSION` 文件为准，
> 用例数以 CI 全量运行为准，本文件不写死具体数字（3A：写死数字会随版本漂移误导新人）。

## 1. 项目定位

`fnmedia-ext` 是飞牛 fnOS **影视应用（trim.media）的在线资源扩展**，以「可逆接管」方式工作：

- 在私有 socket 上启动 FastAPI，抢占官方 `trim_media.sock`，把部分请求改写为在线资源结果；
- 退出/崩溃时原子换回官方 socket（fail-closed），官方 App 不受破坏；
- 自带应用内管理页 `/v/online-admin`，不依赖官方前端改造。

交付物是 `.fpk`（飞牛应用中心安装包），版本号来自仓库根 `VERSION` 文件。

| 项 | 值 |
|---|---|
| 包名 | `fnmedia-ext` |
| 依赖 | `fastapi==0.162.2` / `uvicorn==0.54.0` / `httpx==0.28.1`（`wasmtime` 仅完整版网盘/DDUO 特性） |
| Python | 声明 `>=3.11`；CI 用 3.12；本机开发是 3.13（见 §12 坑位） |
| 安装依赖 | `install_dep_apps = trim.media` |
| 管理页 | `/v/online-admin` |

## 2. 目录职责

| 路径 | 作用 |
|---|---|
| `proxy/` | 全部运行时 Python（FastAPI 应用、路由、上游客户端、缓存） |
| `proxy/assets/drpy/` | Node sidecar 运行时（完整版）：drpy2/drpy3 引擎、`loader.mjs`、`sidecar.mjs`、`idj_host.mjs`（公开构建剥离） |
| `proxy/assets/drpy/idj/` | idj1 插件运行时数据（完整版）：`sub/plugins.json` + `<key>.js`（公开构建剥离） |
| `proxy/assets/admin.html` | 单文件管理页（含全部内联 JS） |
| `tests/` | pytest 套件（用例数以 CI 全量运行为准） |
| `packaging/fpk/` | FPK 骨架：`manifest.in`、`fpkpack.py`、`build.sh`、图标、`cmd/*` 生命周期脚本 |
| `tools/` | 构建/发布工具：`build_stage_win.py`、`public_strip.py`、`sanitize_changelog.py` |
| `deploy/` | systemd 模板与 `install.sh`/`uninstall.sh`（源码部署路径） |
| `docs/` | T4 协议/共存/验收文档 |
| `state/` | 运行时状态（被 `.gitignore` 忽略），见 §4 |
| `dist/` | Linux `build.sh` 的产物目录 |

### `proxy/` 关键模块

| 文件 | 职责 |
|---|---|
| `app.py` | 主应用：路由、请求分流、媒体库注入、播放编排（最大文件，改动需谨慎） |
| `admin_api.py` | `/v/api/ext/*` 管理端接口（与 `app.py` 延迟互相导入） |
| `supervise.py` | socket 接管/还原、官方进程校验 |
| `providers.py` | 在线源抽象：搜索聚合、榜单、分类、idj/drpy 适配 |
| `catalog.py` | 海量分类库：CMS 路由探测、分页、去重、窗口取数 |
| `charts.py` / `chartbind.py` | 豆瓣榜单缓存与持久绑定 |
| `play_proxy.py` / `hls_race.py` | 播放解析：直链代理、HLS 重写、竞速选线 |
| `store.py` / `history.py` | 标题/剧集/播放记录持久化 |
| `config.py` | 配置单例：读写、迁移、备份、源列表 |
| `idj.py` | idj1 插件桥（导入/注册/调用） |
| `drpy.py` | Node sidecar 客户端（JSONL 串行队列） |
| `features.py` | 构建期特性开关（`DDUO` / `ADULT` / `DRPY` / `IDJ`） |

## 3. 运行架构

```
浏览器/飞牛 App → nginx(/v) → /var/run/trim_media.sock → fnmedia-ext(FastAPI)
├─ 普通请求        → 透传官方后端(upstream socket)
├─ /search/list    → 注入在线结果 + 官方本地结果
├─ item/season/episode/play/stream → 伪造链路
├─ mediadb/list · mediadb/sum · item/list · item/<guid> → 注入虚拟库
└─ /v/media/online/* → HLS/分片/密钥 反向代理
```

要点：

- `online` 条目 guid = `md5("on_<provider>_<vodid>")`；media/video/season/episode guid 确定性派生、可反查。
- 播放：HLS 源返回 `/v/media/online/<media_guid>/preset.m3u8`，服务端实时抓 m3u8 并重写分片/密钥 URI；
  mp4 走 `/direct` 流式代理并透传 `Range`（206）。
- 标题与线路落 `state/titles.json`，重启后历史卡片仍可播。
- `_CATALOG_WINDOW_WAIT = 6.0`：分类窗口取数上限，超时降级为空窗并后台补页。

### 请求分类表

`app.py` 的路由表把 `/v/api/v1/*` 分成 `library / browse / search / detail / season / episode /
streams / play / media / favorite / history` 等类；`_LIVE_MERGE_PATHS` 是需要合并在线结果的路径集合。
**改动这些表必须同步 `tests/test_app_split.py::BASELINE_ROUTES`。**

## 4. 状态文件（`state/`）

| 文件 | 内容 |
|---|---|
| `config.json` | 唯一配置真源（含 `config_version`，当前 3） |
| `config.json.bak` / `state/backups/` | 原子写前的备份 |
| `titles.json` | 在线标题/线路 brief 持久化 |
| `history.json` | 播放记录 / 继续观看 |
| `charts.json`（含 `.tmp`） | 豆瓣榜单缓存 |
| `chart_bindings.json` | 榜单条目 ↔ 在线源的持久绑定 |
| `catalog_routes.json` | 各资源站分类路由探测结果 |
| `source_health.json` | 源健康度/冷却 |
| `linepredict_fast.json` | 选线预测缓存 |
| `poster_disk/` | 海报磁盘缓存（可在管理页关闭） |

约定：配置文件必须**原子写**（`tmp` + `replace`）；`config.py` 用 `_LOCK` 串行化写操作；
读取失败要有 `_log.debug` 兜底，不允许静默 `except: pass`（有测试在数宽捕获数量）。

## 5. 配置系统

- 单例：`from config import config`；路径 `proxy/../state/config.json`。
- `CONFIG_VERSION = 3`：低版本自动迁移（v1→v2 fail-closed、v2→v3 fail-open），高版本拒绝静默覆盖。
- 配置写入走 `config.save({...})`，只 patch 指定键；整表重置走 `reset_all()`。
- 资源站列表 `config.sources` 是**唯一事实来源**：内置源、自定义 CMS、idj 插件源、独立库配置都在这里。
  `kind` 字段区分类型（`""` = 普通 CMS，`idj` = 插件源）。

## 6. 特性开关与两种构建

源码只有一份，产出两种包：

| 构建 | 命令 | 特性 |
|---|---|---|
| 完整（full） | `tools/build_stage_win.py` / `packaging/fpk/build.sh` | 全开 |
| 公开（public） | `build.sh --public`（内部调 `tools/public_strip.py`） | 剥离私有特性 |

机制：

1. **整块删除**：`# >>> PRIVATE:TAG` … `# <<< PRIVATE:TAG`（HTML 用 `<!-- -->`，JS 用 `/* */`）。
2. **运行时开关**：`proxy/features.py` 的 `PRIVATE:FEATURE_FLAGS` 块被改写为 `False`。
3. **整文件删除**：`tools/public_strip.py` 的 `DROP_FILES`。

当前私有标签：`DDUO`、`ADULT`、`CATVOD`、`DRPY`、`IDJ`、`PAN`、`SCANLOGIN` 等。

> 新增私有功能时三件事一起做：加 `PRIVATE` 标记、加 `DROP_FILES` 条目、加 `PY_FLAGS`/`JS_FLAGS` 常量，
> 否则公开构建会留下「能看见但跑不起来」的死入口。

## 7. 在线资源层

| 子系统 | 说明 |
|---|---|
| CMS 源 | 苹果 CMS V10 JSON（`/at/json`）为主，兼容 XML（`/at/xml`，入库时归一为 json） |
| 搜索聚合 | 多源并发 + 相关性过滤 + 早返回阈值（`search_all`），软超时保留部分结果 |
| 榜单库（4 个） | 豆瓣周榜 + tag 推荐，缓存 6h；展示/播放解耦：点开详情才实时搜索资源站 |
| 海量分类库（15 类） | `ac=list` 探测子类 → 归并四大类 → 按页直连 `ac=detail&t=&pg=`，22 条/页窗口 + 全局去重 |
| 独立库 | 单源四类交错成一条流；`standalone_sources_active()` 决定是否出现 |
| T4 | 远程 T4 协议接入（见 `docs/T4_*.md`），详情/播放走 `t4_service` |
| 红果短剧 | `hgdj.py`，只查本地已缓存标题 |
| 网盘 | `pan*.py`（夸克/UC/阿里），私有特性 |

### 分类库全集（19 个）

- 常规 15 个（进跨源聚合 `CATS`）：`movie / tv / anime / variety / documentary / uhd /
  shortdrama / overseas / ai_comic / ted / sports / live / kids / opera / music`
- 福利 5 个（只在 `_welfare_on()` 且源 `adult=true` 时建路由，**不进** `CATS`）：
  `adult / ai_adult / jp_adult / domestic / europe_adult`
- `ai_adult`（🔞🤖AI成人短剧，v1.2.19 新增）合并：`AI成人短剧 / AI成人漫剧 / AI擦边短剧 /
  AI伦理短剧 / AI情色短剧 / 成人短剧 / 成人漫剧 / 成人微短剧`。
  判定顺序必须是 `_AI_ADULT_KW` → `_AI_COMIC_KW` → `_EXCLUDE_KW`，否则「AI成人漫剧」会被
  「漫剧」抢进 AI 漫剧库、被排除表裸词「AI」丢弃。
- 新增分类要同步 5 处：`CATALOG_GUIDS`（固定 guid）、`catalog_title`、`WELFARE_CATS`、
  `libfilter._KNOWN_CATALOG_CATS` 与福利集合、`app.py` 里 `ADULT_CAT` 的四处门控。
- **二级库目录（二级分类卡）已整体下线（v1.2.30）**：`catalog.SUBCAT_CATS = frozenset()`，
  全部分类一律不注入二级卡；一级库回归纯影片海报墙。旧二级 guid 走
  `_catalog_subcat_list/_catalog_subcat_detail` 兜底返回空墙/空目录，不报错。
  子类路由机制（`_subcat_routes/_subcat_pc/SUBCAT_SEP`）保留，恢复功能只需把
  `SUBCAT_CATS` 改回白名单并重建 `_catalog_subcat_cards`。

## 8. idj1 插件子系统

idj1 = iDuanJu 插件协议：**单文件 JS** `export default { home, category, search, detail, play }`
+ `host.*` 宿主 RPC。

### 数据与标识

- 脚本目录：`proxy/assets/drpy/idj/sub/<key>.js`，注册表 `sub/plugins.json`。
- `key = sha1(id + "|" + version + "|" + md5(entry_source))[:14]`；插件升版会换 key，
  导入时自动清理不再被注册表引用的旧 `.js`（`_prune_orphan_scripts`）。
- 注册进 `config.sources` 后：`id = idj-<key>`、`api = idj://<key>`、`kind = idj`、`_script_key = <key>`。
- 同一份状态两个入口：管理页「导入订阅」卡片（导入/列表/启停/删除）+「资源站」列表（启停/删除），
  两者都读写 `config.sources`，不会出现双份状态。

### 导入链路

```
订阅 JSON {name, plugins:[{name,type,manifest}]}
  → _fetch_one() 并发(6 路)下载 manifest + 入口源码，并做 novel/music 过滤
  → _install() 串行：校验 integrity、落盘、写 registry、注册 config.sources
  → _prune_orphan_scripts()
```

- 订阅里的相对 `manifest` 解析到订阅同目录；`entry` 依次尝试 `<entry>`、`<entry>.idjplugin`。
- **过滤规则**：`type ∈ {novel, novel·a, novel.a, music}` 或名称/类型命中
  `novel / 小说 / music / 音乐 / mv` → 跳过，错误表记 `影视库过滤：novel/music`。
- 实测：`https://xduo.bbroot.com/idj/duanju.json` → 42 个视频插件 + 8 个被过滤，约 48s（6 路并发）。

### 执行与播放

- 复用 `drpy.py` 的**常驻 Node sidecar**（单进程、JSONL、内部串行）；`site.engine == "idj"`
  时 `sidecar.mjs` 转到 `idj_host.mjs`，沙箱内只允许 manifest 声明的域名。
- 独立库首屏：`providers.idj_home_titles()` 有 60s 缓存 + 单飞；
  `mediadb/list` 只点火（`idj_home_warm`）不阻塞；`item/list`、`mdb/<guid>` 用
  `idj_home_quick(wait=6s)`，超时先回空墙、后台补数据。
- 详情懒加载：`app._load_idj_detail()` 按 guid 单飞（`_IDJ_DETAIL_FUT`），并发点开只打一次 sidecar。

### 管理接口

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v/api/ext/source/import-idj` | `{url}` 或 `{text}`；返回 `{import:{added,updated,items,errors}, sources:{...}}` |
| GET | `/v/api/ext/idj/status` | 已安装插件列表（含 `enabled` / `script_ready` / `type` / `adult`） |
| POST | `/v/api/ext/idj/remote-toggle` | `{key, enabled}` |
| POST | `/v/api/ext/idj/remote-remove` | `{key}` |

这四个接口与 UI 卡片都在 `PRIVATE:IDJ` 块内，公开构建会被剥离。

## 9. DRPY 子系统

- `drpy.py` 启动/复用一个 Node 进程（`sidecar.mjs`），Python 侧按 JSONL 收发，内部严格串行。
- 支持 drpy2（TVBox type=3 的 `.js`）与 drpy3（ESM）两套引擎，按 `site` 形态分流。
- Windows/Node 24 兼容点（缺一不可，已踩过）：
  - `loader.mjs` 的 `resolve()/load()` 把 `C:/...` 转 `pathToFileURL().href`；
  - `idj_host.mjs` 用 `fileURLToPath(import.meta.url)` 取目录；
  - `drpy.py` 的 `Popen` 必须 `text=True, encoding="utf-8", errors="replace"` 且 `PYTHONUTF8=1`。

## 10. 管理页与 API 约定

- 页面：`/v/online-admin`（`proxy/assets/admin.html`，单文件、内联 JS，无构建步骤）。
- 前端请求：`jget(path, timeoutMs=15000)` / `jpost(path, body)`，返回 `{code, msg, data}`，`code==0` 为成功。
- 鉴权（2026-12-05 起）：`/v/api/ext/*` **写端点须带管理令牌**
  （`Authorization: Bearer` 或 `x-fnmedia-admin-token` 头，后端
  `admin_api._require_admin_write`）；登录接口与只读 GET 放行。
  令牌首次生成时记入服务日志（仅显示一次）与 `state/config.json` 的
  `admin_token` 字段；登录卡另有“生成令牌”首次取令牌入口（`POST
  /v/api/ext/admin/token/setup`，仅从未成功登录过时可用，首次成功登录后
  永久关闭），登录后“管理令牌”卡片可“显示 / 复制当前令牌”（`POST
  /v/api/ext/admin/token/reveal`，须已登录）。此前 2026-11-09 曾决定不加鉴权，
  已由 owner 在 2026-12-05 重新决定取代。
- 新增页面卡片时，记得在 `switchPage("<page>")` 的钩子里补一次加载调用。

## 11. 构建与打包

### Windows（本机主用）

```powershell
# 1) 组装暂存目录（等价 build.sh 的 full 语义，不跑 public_strip）
python tools/build_stage_win.py --stage 'C:\Temp\fnmedia-stage' --no-pycache

# 2) 打包 + 自校验
$env:PYTHONIOENCODING='utf-8'
python packaging/fpk/fpkpack.py --stage 'C:\Temp\fnmedia-stage' `
  --out 'F:\data\_fpk_extract\v1.2.13\fnmedia-ext-<ver>.fpk' --verify
```

> **绝对不要** `--stage .` 或指向仓库目录：脚本会 `rmtree` 该目录。

### Linux / CI

```bash
bash packaging/fpk/build.sh --fnpack /path/to/fnpack      # 产物 dist/fnmedia-ext-<ver>.fpk
bash packaging/fpk/build.sh --public --fnpack /path/to/fnpack
```

GitHub Actions（`.github/workflows/build-fpk.yml`）：tag `v*` 触发 → 先跑 pytest（3.12）→
校验 tag 与 `VERSION` 一致 → full（可选 public）→ 发布 Release。

### FPK 格式（易错）

`.fpk` **不是 zip**，而是：

```
gzip( tar( manifest, app.tgz, ICON.PNG, ICON_256.PNG, cmd/*, config/*, wizard/* ) )
app.tgz = gzip( tar( repo/... ) )
```

校验只能这样读：

```python
with tarfile.open(fpk, "r:gz") as outer:
    app = outer.extractfile("app.tgz").read()
inner = tarfile.open(fileobj=io.BytesIO(app), mode="r:gz")
```

打包后必须确认：`VERSION` 正确、`__pycache__` 为 0、`tests/` 不在包内、关键文件（如
`proxy/idj.py`、`proxy/assets/drpy/idj_host.mjs`）存在。

## 12. 测试

```powershell
# 全量（约 7~8 分钟）
python -m pytest tests/ -q -p no:cacheprovider `
  --basetemp='C:\Users\<user>\AppData\Local\Temp\ptX'

# 单文件 / 关键字
python -m pytest tests/test_idj.py -q --basetemp=... -k import
```

坑位（均已实测）：

1. **Windows 必须传 `--basetemp`**，否则 `pytest-current` 目录会 PermissionError。
2. **测试之间不隔离**：`conftest.py` 只加 `sys.path`，配置与 `state/` 是共享的。
   因此有 5 个用例在全量运行时稳定失败、单独运行全过：
   - `test_library_visibility.py::test_default_can_be_switched_off`
   - `test_library_visibility.py::_AclEndpointTests::test_lib_order_endpoint_and_mediadb_list_applies_it`
   - `test_p0p1_resume_favorite.py::BugReproTests::test_t4_episode_resume_keeps_latest_interaction`
   - `test_p0p1_resume_favorite.py::BugReproTests::test_t4_title_record_resumes_first_episode`
   - `test_poster.py::test_poster_disk_cache_disabled_means_no_read`
   这 5 个在**未改动的 v1.2.15 基线上同样失败**，属于既有顺序污染，不是功能回归。
   判断回归要用「同一基线对照跑」，不要只看失败数量。
3. `test_p2_except_counts.py` 会统计全仓宽捕获 `except Exception` 的总数（基线 639）。
   新增宽捕获要么加 `_log.debug(...)`，要么改成窄捕获，否则会红。
4. `tests/test_idj_phase2.py` 会往**产品目录** `proxy/assets/drpy/idj/sub/` 写临时脚本并改 registry，
   跑完自行清理；不要在该目录手工留文件。
5. **不要给 pytest 设 `PYTHONIOENCODING=utf-8`**：`test_build_workflow.py` 会用子进程跑脚本，
   子进程输出 UTF-8、父进程按 GBK 解码 → 3 个用例必失败（属环境假阳性，去掉该变量即过）。

## 13. 已知问题（按优先级）

| # | 问题 | 位置 | 处理 |
|---|---|---|---|
| 1 | ~~`POST /v/api/ext/source/import-idj` 抛 `NameError: name 'config' is not defined`~~ | `proxy/admin_api.py` 的 `ext_import_idj()` | **v1.2.18 已修**：改为 `cfgmod.config.import_idj_sources(rows)`（模块顶部已 `import config as cfgmod`，不要新增全局 `config`）；回归测试 `tests/test_idj_admin_import.py` |
| 2 | ~~5 个顺序污染用例（见 §12）~~ | `tests/conftest.py` | **v1.2.28 已修**：autouse fixture 快照/恢复 `config.config` 单例；测试不再互相污染 |
| 3 | 本机 Python 3.13、CI 3.12 | — | 依赖锁按 3.12 验证；3.13 下注意 `asyncio` 行为差异 |
| 4 | 公开构建残留 idj 分支代码 | `app.py` / `providers.py` / `config.py` | 入口与 `idj.py` 已剥离，残留分支是惰性导入的死代码，不会崩；要彻底清理需补 `PRIVATE:IDJ` 块 |
| 5 | ~~Web 缺 `/v/api/v1/user/getData` 本地拦截~~ | `app.py` | **v1.2.28 已修**：`catch_all` 前新增本地路由，虚拟库 guid 返回 `code:0` 空数据；这是网页端“网络异常”的根因 |
| 6 | ~~缺密集缓冲快照 / 子类同义归并~~ | `catalog.py` | **v1.2.28 已修**：`catalog_dense.json` 快照（原子写，`FNM_STATE_DIR` 可隔离）+ `_FINE_SYNONYMS` 同义归并（含“片”后缀） |
| 7 | ~~idj 插件脚本存放于应用目录~~ | `state/idj/sub/` | **v1.2.28 已修**：默认落 `state/idj/sub/`，启动自动迁移旧目录，`_site()` 用绝对路径 |
| 8 | ~~配置导出/备份不含 idj 脚本正文~~ | `admin_api.py` / `config_export.py` | **v1.2.28 已修**：导出 `version:3` + `idj_scripts`（base64），导入/恢复先写脚本再重建 registry |
| 9 | ~~`_prewarm_catalog` / `status()` 只覆盖常规 15 类~~ | `app.py` / `catalog.py` | **v1.2.28 已修**：预热走 `visible_categories()`，`status()` 同步福利库键 |
| 10 | ~~TV/App 进入二级分类目录“加载失败”~~ | `client.py` / `app.py` | **v1.2.29 已修后 v1.2.30 整体下线**：二级卡从全部分类移除，`SUBCAT_CATS=frozenset()`；旧 guid 空墙兜底。挂卡类“加载失败”入口不复存在 |

## 14. 编码约定

- 注释/文档用中文，标识符、命令、日志保持原文。
- 禁止 `except: pass`；宽捕获必须 `_log.debug(..., exc_info=True)`（有测试计数）。
- 配置/JSON 落盘一律原子写（`tmp` → `replace`）。
- 后台任务用 `_managed_task(coro, name=...)` 登记，便于 `/v/api/ext/status` 观察。
- `type="Directory"` 的节点必须保持 `video_guid=""`、`path=""`、`file_name=""`、
  `runtime=0`；TV 出口 `normalize_card` 只能给非目录节点补 `video_guid`，否则
  客户端会按视频身份解析虚拟文件夹并整页报“加载失败”。
- 大文件（`app.py` 约 28 万字节）改动尽量局部化；跨模块引用用**延迟导入**避免环形依赖。
- 新增路由 → 同步 `tests/test_app_split.py` 的 `BASELINE_ROUTES` 与路由计数。
- 新增源类型 → 同步 `providers._source_kind_of()`、`catalog._NON_CMS_KINDS`、`playback_target.mode()`。

## 15. 版本与交付

1. 改 `VERSION`（三段式，如 `1.2.18`）；不要动 `pyproject.toml` 的 `version`（包元数据，长期未同步）。
2. 打包 → 校验 → 计算哈希：

```powershell
$h = (Get-FileHash -Algorithm SHA256 'fnmedia-ext-1.2.18.fpk').Hash
"$h  fnmedia-ext-1.2.18.fpk" | Set-Content 'fnmedia-ext-1.2.18.fpk.sha256' -Encoding ascii
```

3. 交付目录（本机）：`F:\data\_fpk_extract\v1.2.13\`，同时附对应 `.patch`（`git diff <base>..HEAD`）。
4. 交付前自检：版本号、包内文件、`__pycache__`/`tests` 为 0、sha256 与 `.sha256` 一致。

## 16. 版本演进（本次会话 v1.2.15 → v1.2.17）

| 版本 | 内容 |
|---|---|
| v1.2.15 | idj1 全链路移植：订阅导入、独立库、播放、Web GET 兼容、novel/music 过滤 |
| v1.2.16 | 管理页 idj 卡片 + 导入/启停/删除 UI；首屏有界等待；详情单飞；孤儿脚本清理；公开构建剥离 `IDJ` |
| v1.2.17 | 订阅导入 6 路并发 + 后台线程执行（42 插件 185s → 48s）；宽捕获收窄 |
| v1.2.18 | 修复 `ext_import_idj` 的 `NameError: config`（导入必失败）；补接口级回归测试 |
| v1.2.19 | 新增福利库 `ai_adult`（🤖AI成人短剧），合并 AI 成人短剧/漫剧等分类名 |
| v1.2.26 | 修复 AI成人短剧“一直建库中”：福利父类子类继承 + building 状态 + 关键词大小写 + 恢复 WELFARE_CATS 全集 |
| v1.2.27 | 修复父类继承复活黑名单类目 + libfilter AI 词表大小写导致的串库 |
| v1.2.28 | Web “网络异常”根因（getData 本地拦截）+ 路由刷新补跑 + idj 脚本迁 state/导出内嵌 + dense 快照 + 子类同义归并 + 二级库 7 类白名单 + 福利预热/status + 测试顺序污染修复 |
| v1.2.29 | 修复 TV/App 二级目录“加载失败”：Directory 卡不补 video_guid + 空墙 total 自洽 + cached_subcat 即时出墙/后台深翻 |
| v1.2.30 | 二级库目录整体下线：SUBCAT_CATS 清空 + 卡片构造/注入/预热移除 + `catalog_subcat_enabled` 键与管理页开关删除 + 旧 guid 空墙兜底 |

### AI成人短剧库 / 福利库排障要点

- 「建库中…」不是进度，是前端对 `count==0` 的旧文案。现在只有 `catalog._refreshing=True` 才显示“建库中…”，
  扫描完成后仍 0 路由会显示“暂无可用分类”，代表**当前启用的源没有该类目**（不是 bug）。
- 判断某福利库为何为空，先看源分类表：`GET {api_base}?ac=list`，确认是否存在：
  `AI成人*`（ai_adult）、`日韩成人/日本无码`（jp_adult）、`国产专区/传媒名`（domestic）、`欧美无码`（europe_adult）。
- 父类继承在 `catalog.resolve_leaf_cat()`；新增福利分类时同步 `_AI_ADULT_KW`/`WELFARE_CATS`/`CATALOG_GUIDS`/`vlibs.CATALOG_CAT_LABEL`/`libfilter._KNOWN_CATALOG_CATS`。
- `ai_adult` guid 固定 `87fb57b7264f44867010a19fac71d9e4`（官方 1.2.19+ 同值），改它会让客户端旧库卡变孤儿。

验证结论（v1.2.30）：全量通过、0 失败（Windows 必须带
`--basetemp`，不要设 `PYTHONIOENCODING`）；真实订阅导入 42 个插件、过滤 8 个
小说/音乐站点、0 失败。具体数字以 CI 全量运行为准。

## 17. 常用命令速查

```powershell
# 语法/导入自检
python -m compileall -q proxy tools
cd proxy; python -c "import providers, app, idj, features; print('ok')"

# 公开构建演练（务必在拷贝上跑）
python tools/public_strip.py <copy-dir>
```

> `public_strip.py` 会**直接删除**目标目录里的私有文件，永远不要对仓库本体执行。

## 18. 红果剧场（官方路线，v1.3.0）

- 架构与官方一致：内嵌 Node 内核（hongguo-web，127.0.0.1:18099，compat/compat-tc）
  → resolver（127.0.0.1:18821，MacCMS provide/vod）→ 普通 CMS 源 + 独立库。
  不要再走自建虚拟库逐入口补丁；`hgdj_enabled()` 恒 False，hgdj.py 只剩开关/诊断/建库统计。
- 播放必须带 `mode=hls`（hls_race 解析时追加）：红果全 HEVC，Web/App 直出 MP4 解不了，
  靠 compat-tc 转 H.264 HLS。转码单并发、限线程、nice 低优先级；ARM 用 ultrafast。
- 列表只带第 1 集占位，集数在 remarks；`inject.is_tv` 认「N集」判剧集，否则无选集墙。
- resolver 挂了在引擎健康检查时自动拉起；状态含 resolver_alive/loadavg。
- 需 NAS Node.js v24；node 探测走 `node_runtime.py`（v24 优先 + 实跑验证，坏版本跳过）。

## 19. CPU 与并发纪律

- 建库探测并发已下调（PROBE_CONCURRENCY=6）；转码/建库/搜索竞速同时跑时播放优先。
- sidecar 队列有截止时间快速失败；idj 搜索不竞速、只显示可播线路（用户定规）。

## 20. 发布与测试包

- 测试包文件名不带版本号（fnmedia-ext-test.fpk），不为测试升 VERSION/写 CHANGELOG，
  包内构建戳保留。
- 正式版才升 VERSION + 打 tag + Release 附 FPK 与 .sha256（updater 强制校验）。
- 管理页文案保持精简：说明一句话，诊断只给结论不给原始字典。
