# AGENTS.md · fnmedia-ext 工程说明

> 本文件是给后续接手者（人或 AI）的仓库级说明：讲清楚「这是什么、代码怎么跑、改动要遵守什么、坑在哪」。
> 内容基于对当前工作副本的通读与实测（2026-12-03，HEAD = v1.2.19）。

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
| `tests/` | pytest 套件，169 个文件，约 1650 用例 |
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


## 11. 构建与打包

## 12. 编码约定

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


