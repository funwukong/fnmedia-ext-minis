#!/usr/bin/env python3
"""fnmedia-ext 运行配置（可热加载）。state/config.json。"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import threading
import time as _time
from pathlib import Path

import features
from providers import DEFAULT_SOURCES
import config_stages

try:
    from fnlog import get_logger
except Exception:  # 独立运行 / 旧打包缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("config")

_STATE = Path(__file__).resolve().parent.parent / "state" / "config.json"
_LOCK = threading.RLock()
# maybe_reload 的 stat 节流窗口（秒）：热路径每次请求都会触发一次配置
# 新鲜度检查，state 在机械盘/网络卷时 stat 开销可感知。
_STAT_CHECK_INTERVAL = 1.0

# 配置版本号：升级时按版本做迁移（见 Config.load）。
# v2：多用户可见性默认改 fail-closed（acl_default_visible/acl_default_online
# 由 True 改 False；旧配置首次加载时一次性翻成 False，见 load() 的 v1→v2 迁移）。
# v3：多用户可见性默认改回 fail-open（两项由 False 改回 True；v2 存量配置
# 首次加载时一次性翻回 True，见 load() 的 v2→v3 迁移——v1 配置走完整链
# v1→v2→v3，最终仍为 True）。
CONFIG_VERSION = 3
# 每次保存前保留的旧配置备份份数。
BACKUP_KEEP = 5

# 慢线起播预算（秒）：每次读取时夹取 [0.8, 2.8]，非法值回落默认值。
MAIN_READY_BUDGET_DEFAULT = 2.4
MAIN_READY_BUDGET_MIN = 0.8
MAIN_READY_BUDGET_MAX = 2.8


def clamp_main_ready_budget(raw) -> float:
    """把任意输入归一化为慢线起播预算：非法/非有限值回落 2.4，否则夹取 [0.8, 2.8]。"""
    import math

    try:
        v = float(raw)
    except (TypeError, ValueError):
        return MAIN_READY_BUDGET_DEFAULT
    if not math.isfinite(v):
        return MAIN_READY_BUDGET_DEFAULT
    return min(max(v, MAIN_READY_BUDGET_MIN), MAIN_READY_BUDGET_MAX)


# 跳过片头/片尾秒数上限（秒）：单边 0~300；非法/非有限值回落 0。
SKIP_SECONDS_MAX = 300


def clamp_skip_seconds(raw) -> int:
    """把任意输入归一化为跳过秒数：非法/非有限值回落 0，否则夹取 [0, 300]。"""
    import math

    try:
        v = float(raw)
    except (TypeError, ValueError):
        return 0
    if not math.isfinite(v):
        return 0
    return min(max(int(v), 0), SKIP_SECONDS_MAX)


def parse_config_version(raw):
    """解析存量 config_version：返回 int，无法确定时返回 None。

    接受 int、整数 float（如 2.0）、数字字符串（如 "2"、"2.0"）；
    非数字字符串（"abc"）、None、非整数 float（2.5）、bool、空串等一律返回 None，
    调用方不得将其误判为 v1（否则会重跑破坏性迁移，翻掉用户显式设的值）。
    与 p0p1-config（P1-11）同一函数、同一语义，合入时去重。
    """
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float):
        return int(raw) if raw.is_integer() else None
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            return int(s)
        except ValueError:
            pass
        try:
            f = float(s)
        except ValueError:
            return None
        return int(f) if f.is_integer() else None
    return None


def _backup_dir() -> Path:
    return _STATE.parent / "backups"


def _backup_order_key(b: Path) -> tuple[float, str, int]:
    """备份新旧排序键：mtime → 文件名时间戳 → 同秒序号。

    同一秒内多次保存产生 config-TS.json、config-TS-1.json、…；
    只按名字排序会把 -1 排在 plain 之前（'-' < '.'），误删较新的备份；
    只按 mtime 排序则在 mtime 打平时（同秒/粗粒度文件系统）同样排错。
    后缀数字就是生成顺序：plain=0，-N=N。
    """
    try:
        mtime = b.stat().st_mtime
    except OSError:
        mtime = 0.0
    m = re.match(r"^config-(\d{8}-\d{6})(?:-(\d+))?\.json$", b.name)
    if m:
        return (mtime, m.group(1), int(m.group(2) or 0))
    return (mtime, "", 0)


def _backup_bytes(data: bytes) -> Path | None:
    """把给定的配置字节写一份带时间戳的备份，只留最近 N 份。"""
    try:
        d = _backup_dir()
        d.mkdir(parents=True, exist_ok=True)
        import datetime

        ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        dst = d / f"config-{ts}.json"
        # 同一秒内多次保存不覆盖已有备份。
        i = 1
        while dst.exists():
            dst = d / f"config-{ts}-{i}.json"
            i += 1
        dst.write_bytes(data)
        os.chmod(dst, 0o600)
        # 按新旧删最旧：见 _backup_order_key，同秒备份只按名字会误删新备份。
        for old in sorted(d.glob("config-*.json"),
                          key=_backup_order_key)[: -BACKUP_KEEP]:
            try:
                old.unlink()
            except OSError:
                pass
        return dst
    except Exception as e:
        _log.warning("config backup failed: %s: %s", type(e).__name__, e)
        return None


def _backup_config() -> Path | None:
    """把当前 config.json 复制一份带时间戳的备份，只留最近 N 份。

    保留给外部调用（测试/手动备份）；_persist 改走写前备份，见下。"""
    try:
        if not _STATE.is_file():
            return None
        return _backup_bytes(_STATE.read_bytes())
    except Exception as e:
        _log.warning("config backup failed: %s: %s", type(e).__name__, e)
        return None


def _restore_from_backup() -> dict | None:
    """主配置损坏时按时间倒序尝试备份，返回第一个能解析的备份内容。"""
    try:
        # 按新旧倒序：见 _backup_order_key，同秒备份只按名字会把旧备份排在前面。
        backups = sorted(_backup_dir().glob("config-*.json"),
                         key=_backup_order_key, reverse=True)
    except Exception:
        _log.debug("_restore_from_backup failed", exc_info=True)
        return None
    for b in backups:
        try:
            j = json.loads(b.read_text(encoding="utf-8"))
            if isinstance(j, dict):
                _log.error("config corrupted, restored from backup: %s", b.name)
                return j
        except Exception:
            _log.debug("_restore_from_backup failed", exc_info=True)
            continue
    return None

# 噪音关键词：标题或备注命中则不注入（电影解说、预告、花絮等）。
# P2：AI漫剧 / 漫剧 / 动态漫画已是正式分类（catalog.ai_comic），不再当噪音过滤。
JUNK_KEYWORDS = [
    "电影解说", "影视解说", "解说", "预告片", "预告", "花絮", "抢先", "枪版",
    "彩蛋", "删减", "片场", "开机", "特辑",
]

DEFAULTS = {
    "config_version": CONFIG_VERSION,
    "extension_enabled": True,
    "sources": [dict(s) for s in DEFAULT_SOURCES],
    # 被删除的内置源 id（自定义源删除时直接从 sources 移除）
    "removed_ids": [],
    "max_per_keyword": 12,
    "filter_junk": True,
    "junk_keywords": JUNK_KEYWORDS,
    # 在线资源前排展示（在线片库更齐全，默认前排）
    "online_first": True,
    # 播放线路健康探测与自动换线：当前线路解析失败/文件不存在时，自动探测同集其他
    # 线路并切到首个可用线路；坏线短时记忆，起播自动跳过（关闭则保持纯手动选线）
    "line_autofail": True,
    # 网盘分类媒体库：按网盘目录分类建立多张独立库卡片。
    "pan_lib_enabled": True,
    # 完全自动选最快线：起播时并行竞速探测前若干条候选线路，选首字节延迟最低的线；
    # 最快线短时记忆，同一集后续/重放稳定用它（手动在播放器切线仍被尊重）
    "line_fastest": True,
    # 固定线直出（解冻第 1 项）：用户手动选了某条线路后直接出流，不再先探活；
    # 已知坏线仍故障切换到首个可用线；自动起播不受此开关影响，仍走竞速流程。
    "fixed_line_direct": True,
    # 播放中静默换线（解冻第 3 项）：auto 起播的线路在播放中劣化（分片持续
    # 变慢）时，按已实测的分片耗时/吞吐静默切到同集更快的线，不打断播放、
    # 不弹提示；用户手动选线不受影响（劣化只走既有故障切换）；每集 30 秒
    # 内最多换一次，连续换线失败 3 次后回退原线；关闭则恢复旧行为。
    "mid_playback_switch": True,
    # 海报速度角标：列表卡标题后缀显示该片各线路实测吞吐的最大值
    # （_LINE_SPEED 指数滑动平均，1 小时过期；无实测值不显示）。
    # 只读已有实测值，角标路径不发任何网络请求。默认开。
    "poster_speed_badge": True,
    # 分片 CDN 直连绕行（v1.2.8）：对白名单内、且不需要服务端额外请求头的源，
    # 分片请求直接 302 到 CDN，服务器不再转发字节（省带宽/CPU）。
    # 默认关：各 CDN 对 302/Range/防盗链行为不一致，需按源逐条开启验证。
    "seg_direct_enabled": False,
    # 允许直连的 host 后缀白名单（如 "cdn.example.com"、"example.com" 命中子域）。
    "seg_direct_hosts": [],
    # 播放清单缓存 TTL（秒）：点播清单带 #EXT-X-ENDLIST、内容不可变，缓存可
    # 放长；直播清单必须短。分片 URL 多带时效签名，TTL 必须明显短于签名
    # 有效期——默认 600/120 与拆分前常量一致，实测后再按源调整。
    "playlist_ttl_vod": 600,
    "playlist_ttl_live": 120,
    # 自动选最快线时最多参与竞速的候选线路数（控制起播开销）
    "line_fastest_max": 6,
    # 竞速超时预算（秒）：超时未响应的线路本轮判慢，不阻塞起播
    "line_fastest_timeout": 4.0,
    # 默认线（高质量源）领先优势（秒）：它在该优势内返回就算赢，避免无谓抖动
    "line_fastest_prefer": 0.25,
    # 慢线起播预算（秒）：仅慢源（爬虫/drpy/专有解码/小雅）main.m3u8
    # 首个请求的最长等待；每次取 main 时实时读取并夹取 [0.8, 2.8]，
    # 改值即时生效，无需重启。
    "main_ready_budget": MAIN_READY_BUDGET_DEFAULT,
    # 二级目录冷片按需绑定等待预算（秒）：冷片首次进二级线路墙时，本次请求内
    # 等待搜索绑定的上限；快源未命中则在剩余窗口内补一次全源，耗尽后后台兜底。
    # 默认 8.0；0 = 本次请求不等待、只后台绑定（重进/重试即有）；夹取 [0, 25]。
    "folder_bind_wait": 8.0,
    # —— 本片线路预测（linepredict）：浏览海报时对首屏影片的少数候选线做轻量探活，
    # 预测出本片最快线并记忆，点播放零竞速秒播；取代旧的全局源测速 speedbench ——
    # 是否在海报/搜索列表阶段对可见影片做轻量预热
    "linepredict_enabled": True,
    # 每张海报最多探测的候选线数（只探最可能起播的前几条，避免压源站）
    "linepredict_max_lines": 3,
    # 预热结果记忆时长（分钟）
    "linepredict_ttl_min": 30,
    # 浏览时探活：分类/搜索/榜单列表返回后，后台对首屏前几部影片的少数候选线
    # 做轻量探活，结果只写 linepredict 记忆（不写最快线记忆）；关掉恢复旧行为。
    "browse_probe": True,
    # 可信预测线零竞速直出（默认开）：记忆新鲜且够快时点播放直接用该线、
    # 跳过竞速；关时恢复旧行为（预测线只作竞速候选排序种子）。
    "linepredict_zero_race": True,
    # 跳过片头/片尾（仅剧集点播 HLS 清单剪裁，电影/直播不剪；默认全关）：
    # 开关开且秒数 >0 时，起播清单剪掉片头/片尾分片（整分片剪，不切分片），
    # play/info 与 stream/list 的 duration 同步扣减；片长 <= 片头+片尾
    # 时不剪。秒数夹取 [0, 300]，改值即时生效（清单缓存键含跳过签名，
    # 改后不命中旧缓存）。
    "skip_intro_enabled": False,
    "skip_intro_seconds": 0,
    "skip_outro_enabled": False,
    "skip_outro_seconds": 0,
    # 启动预热方式：realtime=重启后后台逐部搜源绑定（方案A，默认）；
    # persist=热门片绑定结果落盘，重启直接恢复线路、少重新搜源（方案B）
    "prewarm_mode": "realtime",
    # ---- 内存缓存预算（运行期实时读取，改档立即生效）----
    # 档位：standard=标准（旧版行为）、low=低内存（小内存 NAS/容器）、
    # custom=自定义（用下面四个 _mb 键）。四个键单位均为 MB。
    "cache_budget_profile": "auto",  # auto=按总内存选档（≤1.5GB 用 low）
    "agg_cache_mb": 128,        # 搜索聚合结果缓存字节上限
    "playlist_cache_mb": 64,    # 改写后播放清单缓存字节上限
    "hls_reg_cache_mb": 64,     # HLS 线路注册表缓存字节上限
    "poster_cache_mb": 64,      # 成功海报内存 LRU 字节上限
    # 成功海报磁盘缓存上限（MB）；0 = 关闭磁盘缓存（恢复纯透传行为）
    "poster_disk_cache_mb": 256,

    # 海报防盗链镜像：命中左侧 host 的图片改抓右侧 CDN。内置表见
    # adfilter.HOSTS_MIRROR（品牌词匹配，覆盖该品牌所有图床子域）；
    # 这里放用户自己补充的 [["源host或品牌词","镜像域"], ...]。
    "poster_mirror_hosts": [],

    # 源排序模式：auto=实测质量+健康度自动排序（默认）；user=用户拖拽顺序优先
    # （source_user_order 列表里的源按序排，未列出的仍按 auto 排在后面）。
    "source_sort_mode": "auto",
    "source_user_order": [],

    # 运行缓存自动定时清理：每 N 小时清一次搜索/榜单/海量库缓存并自动重建路由
    # （与管理页「一键清理」同动作；titles 不清避免重启，health 保留防选源退化）。
    "auto_cache_clear_enabled": True,
    "auto_cache_clear_hours": 6,
    # 虚拟“热门榜单”四库媒体库（豆瓣真实周榜/标签榜）
    "hot_library_enabled": True,
    # 虚拟“海量分类”四库媒体库（苹果 CMS 分类深翻）。与热门榜单相互独立开关。
    "catalog_library_enabled": True,
    "t4_library_enabled": True,
    # 扩展（成人）资源库独立开关：开启后，已被源标记为「福利分类(adult)」的
    # 源才把 ADULT_CAT 纳入浏览。默认关闭：不建路由、不抓取、不显示。
    "welfare_library_enabled": False,
    # 置顶的虚拟媒体库 guid 集合（打开=在飞牛影视媒体库列表置顶，关闭=普通顺序）。
    "pinned_libs": [],
    # 虚拟媒体库显隐/排序/子账号授权（上游 vlibs 设计，按稳定库键 key 配置，
    # 与 guid 解耦）。lib_hidden：管理员隐藏的库键；lib_order：虚拟库自定义
    # 顺序；lib_placement：front/back/after；lib_anchor：after 的锚点本地库
    # guid；lib_acl：{用户 guid: [允许的库键，含 "__online__" 标记]}；
    # acl_default_visible/acl_default_online：未配置账号的默认（True=可见，
    # False=隐藏。识别不到身份的会话也按这两项处理，见
    # vlibs.account_can_see）。新装默认 fail-closed（False）：新子账号
    # 默认看不到虚拟库，需管理员在管理页逐个授权或改回 True；存量配置
    # 已保存的值不受影响（v3 迁移的 fail-open 语义只作用于旧版本配置）。
    "lib_hidden": [],
    "lib_order": [],
    "lib_placement": "front",
    "lib_anchor": "",
    "lib_acl": {},
    "acl_default_visible": False,
    "acl_default_online": False,
    # v1→v2 自动翻出来的标记（P1-B2）：True 表示这两项是迁移自动翻的
    # 或从未被用户改过，v2→v3 迁移可翻回；用户在管理页改过后 save()
    # 会把它清掉，迁移不再翻。默认 True（旧 v2 配置无该标记，沿用旧
    # 行为翻回 True，见 tests/test_config.py 的迁移用例）。
    "acl_v2_auto": True,
    "hot_library_title": "🌐在线热门",
    "hot_limit": 300,          # 四库合计保留条数上限
    "hot_per_source": 120,    # 每个资源站最多抓取的可播条目
    "hot_pages_per_source": 6,  # 每个资源站翻“最近更新”的页数（每页约20条）
    "hot_refresh_interval": 6 * 3600,
    # —— 在线资源会话缓存 state/titles.json（issue #42：搜索越用越慢）——
    # 该文件每次合并搜索结果都会落盘；机械盘/ARM 盒子写几十 MB 要数秒，直接拖慢搜索。
    # 故同时给出「条数上限」和「字节上限」双重裁剪，并把落盘改为后台防抖异步写。
    "titles_cache_max_entries": 4000,   # 最多保留多少条标题（超出丢最旧）
    "titles_cache_max_mb": 4,          # 落盘文件 MB 硬上限（超出按最旧裁剪；0=不按字节限）
    "titles_flush_debounce": 5,        # 落盘防抖秒数：脏后最多等这么久合并写一次（0=立即）
    # 源质量优先级：source_id -> 权重（越高越优先）。未列出的源取内省默认（见
    # providers.source_priority）。热门榜单点击搜源时按 (优先级, 直链数) 排序。
    "source_priority": {},
    # 热门资源解析是否优先高质量源（关闭则只按可播直链数）
    "prefer_quality_source": True,
    # 自动优选（上游 v0.2.47）：在源质量权重基础上，叠加实测健康度（死亡/高失败率/
    # 慢的源排后），让能连通、延迟低的源默认排到更前。默认开启；关掉则只看质量权重。
    "auto_best_source": True,
    "admin_token": "",
    # 管理令牌元数据（admin_token 安全强化，见 proxy/admin_auth.py）：
    # created_at：令牌创建时间（epoch 秒）；老配置没有时升级时打戳为当前时间，
    # 年龄从升级日起算，老令牌本身继续可用。
    # previous/previous_expires_at：轮换下来的旧令牌及其宽限截止时间。
    # grace_hours：轮换后旧令牌仍可用的宽限（小时，默认 24）。
    # max_age_days：令牌最长年龄（天），0 = 不按年龄强制过期（默认，避免
    #   用户久未登录被锁死；如需强制轮换可改成如 90，过期后须重新生成）。
    # setup_done：是否已有过一次成功验令；False 时首次登录取令牌入口可用。
    # admin_auth_max_failures/lockout_seconds/window_seconds：登录限流阈值。
    "admin_token_created_at": 0,
    "admin_token_previous": "",
    "admin_token_previous_expires_at": 0,
    "admin_token_grace_hours": 24,
    "admin_token_max_age_days": 0,
    "admin_setup_done": False,
    "admin_auth_max_failures": 5,
    "admin_auth_lockout_seconds": 900,
    "admin_auth_window_seconds": 900,
    # 仅用于「拉取订阅资源」的可选 HTTP(S) 代理（订阅配置 / spider jar / DRPY 脚本）。
    # 播放、聚合搜索、CMS 探测等一律不走此代理（产品客户端保持 trust_env=False 直连）。
    # 形如 http://user:pass@host:port ；留空表示直连。
    "subscription_proxy": "",
    # 仅用于「访问资源站取源」（聚合搜索 / 分类深翻 / 测速探测 / CMS 详情）的可选
    # HTTP(S) 代理。部分运营商直连资源站超时/被墙，挂代理可显著改善搜索结果与速度
    # （issue #30）。播放、m3u8/分片等媒体流默认仍直连，不增加代理带宽压力。
    # 形如 http://user:pass@host:port ；留空=直连。
    "source_proxy": "",
    # 资源站代理模式："off"=一律直连（忽略已配置代理）；"on"=所有取源都走代理；
    # "auto"=默认直连，仅当某个资源站直连发生连接级失败（重置/超时/DNS等）时，
    # 自动对该站切换到已配置代理重试，其余站点保持直连（推荐）。
    "source_proxy_mode": "auto",
    # 检查/下载插件更新安装包时可选的 HTTP(S) 代理（仅更新用途）。
    # 留空则回退 subscription_proxy，再不行直连。仅存于本机 state，不随包分发。
    "update_proxy": "",
    # 自更新是否提示预发布版（P1-A10）：默认 False，只提示正式版；
    # 设 True 才把预发布（如 1.0.1-beta.1）也当候选。正式版与预发布
    # 同版本号时永远优先正式版。
    "updater_include_prerelease": False,
    # —— 网盘过期转存清理（P1-8，与上游调用点默认值一致）——
    # 默认开启：转存只是可随时重新生成的缓存副本，过期不清理会无限占用
    # 用户网盘空间；TTL 6h：覆盖一次正常观影（点播时实时换链，清理只删
    # 云端副本、不碰进行中的播放会话），又不至于让缓存长期堆积。
    # 清理每小时跑一次（lifespan 内 _pan_cache_loop），开关关则不跑。
    "pan_cache_cleanup_enabled": True,
    "pan_cache_ttl_hours": 6,
    # 网盘播放缓存保留天数（1/3/7 天）；0 表示沿用 pan_cache_ttl_hours。
    "pan_cache_ttl_days": 0,
    # PanSou 网盘搜索（自托管实例；上游同款配置键）。地址默认留空：
    # 旧默认指向某个第三方实例，等于把搜索词发给陌生服务器；未填地址
    # 时网盘搜索线不提供（见 pansou._pansou_available）。存量配置里
    # 已保存的地址不受影响。
    "pansou_enabled": True,
    "pansou_url": "",
    "pansou_cloud_types": "quark,uc,aliyun",
    "pansou_src": "all",
    "pansou_timeout": 30.0,
    "pansou_limit": 30,
    # m3u8 流层去广告总开关（TVBox/OK影视 Pro rules 引擎 + 通用启发式）。
    "ad_filter_enabled": True,
    # 播放时动态检测（无订阅 rules 时，按 DISCONTINUITY 分段+时长/CDN/位置识别广告段）。
    "ad_filter_dynamic": True,
    # 分片编码参数(SPS)指纹去广告：识别"重新编码拼接、无任何结构特征"的广告。
    # 只读分片头 4~32KB，按块时长加权投票 + 多重守卫，判定不确定时绝不删。
    "ad_filter_sps": True,
    # 红果剧场虚拟库：内嵌 hongguo-web 引擎（Node 子进程，127.0.0.1:18099）
    # 提供元数据/解密播放流，只分流红果数据。hgdj_url 留空=内嵌引擎；
    # 填自定义地址=外置同协议服务。解密缓存字节上限默认 2GB。
    "hgdj_enabled": False,
    "hgdj_url": "",
    "hgdj_cache_max_mb": 2048,
    # ---- P2 开关 ----
    # 追剧提醒：开启后，收藏的剧集数变多时在管理页 / _ext/follow 提醒。
    "follow_enabled": True,
    # 源健康自动降级：开启后，连续失败 5 次的源在 3 分钟冷却窗内被搜索跳过。
    "source_health_enabled": True,
    # 域名自愈：开启后，资源站主域名失效时按备用域名列表自动试下一个。
    # 每个源的备用域名：source_id -> [域名/URL/JSON {"host": "..."}]，默认空。
    "domain_heal_enabled": True,
    "source_domain_backups": {},
    # 元数据补全：开启后，详情缺失的年份/地区/简介/海报用同名其他源的条目补齐。
    # 不接任何外部元数据接口。
    "metadata_enabled": True,
    # TMDB 外部元数据补全，默认关闭；不参与搜索、分类和首页首屏。
    "tmdb_enabled": False,
    "tmdb_language": "zh-CN",
    "tmdb_timeout": 5,
    "tmdb_api_base": "https://api.themoviedb.org/3",
    "tmdb_image_base": "https://image.tmdb.org/t/p",
    # 关联作品：开启后，详情页下方挂 recommendations 关联作品（同系列/同分类优先）。
    "related_enabled": True,
}

# 已废弃、需从旧配置里清除的键
_DEPRECATED = {"public_base", "strm_root", "library_visible_users", "t4_sources", "tmdb_api_key",
               # P2-11：已删键。旧磁盘文件里的残留键若不进 _DEPRECATED，会被
               # load() 原样带入内存、后续任一次 _persist 写回，永久保留。
               "catalog_subcat_enabled",  # v1.2.30 二级库目录整体下线时已删
               "catalog_cat_exclude"}  # v1.2.12 已删
_BUILTIN_IDS = {s["id"] for s in DEFAULT_SOURCES}



def _normalize_source(source: dict, *, builtin: bool, override: dict | None = None) -> dict:
    """Normalize persisted/builtin source flags in one place."""
    override = override or {}
    out = dict(source)
    out.update({k: override[k] for k in ("enabled", "name", "api") if k in override})
    out["builtin"] = builtin
    out["standalone"] = bool(override.get("standalone", source.get("standalone", False)))
    out["loose_filter"] = bool(override.get("loose_filter", source.get("loose_filter", False)))
    out["adult"] = bool(override.get("adult", source.get("adult", False))) if features.ADULT else False
    out["xsrc"] = bool(source.get("xsrc", False)) if features.DDUO else False
    out["drpy"] = bool(source.get("drpy", False)) if features.DRPY else False
    # idj1 是完整构建能力；保持插件源的 kind/api/script 元数据。
    out["kind"] = source.get("kind", override.get("kind", ""))
    if out["drpy"]:
        out["xsrc"] = True
    return out


def _coerce_bool(v, default: bool) -> bool:
    """把任意输入归一化为 bool：字符串 "false"/"0"/"no"/"off" 判 False。

    裸 bool("false") 是 True，磁盘上的 "false" 会被误读为开启——
    这是 P1-B4 的根因，中央归一化是唯一修复点。
    """
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    if isinstance(v, str):
        s = v.strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off", ""):
            return False
    return default


def _normalize_config(cfg: dict) -> dict:
    """按 DEFAULTS 类型归一化配置值（P1-B4）。

    磁盘上的 "false"/"0"/字符串数字会被误读，这里在 load()/save()
    中央按 DEFAULTS 的类型强制转换，非法值回默认。未知键（不在
    DEFAULTS 里）原样保留，不动。
    """
    for k, dv in DEFAULTS.items():
        if k not in cfg:
            continue
        v = cfg[k]
        if isinstance(dv, bool):
            cfg[k] = _coerce_bool(v, dv)
        elif isinstance(dv, int):
            try:
                cfg[k] = int(v)
            except (TypeError, ValueError):
                cfg[k] = dv
        elif isinstance(dv, float):
            try:
                cfg[k] = float(v)
            except (TypeError, ValueError):
                cfg[k] = dv
        elif isinstance(dv, str):
            if not isinstance(v, str):
                cfg[k] = dv if v is None else str(v)
        elif isinstance(dv, list):
            if not isinstance(v, list):
                cfg[k] = dv
        elif isinstance(dv, dict):
            if not isinstance(v, dict):
                cfg[k] = dv
    return cfg


class Config:
    def __init__(self):
        self._cfg: dict = {}
        self._mtime = 0
        self._last_stat_check = 0.0
        # 配置代际：每次 load()/_persist() 成功后 +1。热路径上的派生值
        # （如 hls_race 的直连白名单 tuple）按它缓存，改配置立即失效。
        self._rev = 0
        self.load()



    def load(self):
        with _LOCK:
            self._restored_from_backup = False
            _read_missing = False
            j, _read_missing, self._restored_from_backup = config_stages.read_raw(
                _STATE, _restore_from_backup)
            if self._restored_from_backup:
                _log.error("config corrupted, restored from backup")
            if not j and not _read_missing:
                _log.error("no usable config backup, falling back to defaults")
            cfg = json.loads(json.dumps(DEFAULTS))  # deep copy
            cfg.update(j)
            # 中央类型归一化（P1-B4）：磁盘上的 "false"/"0"/字符串数字
            # 在这里按 DEFAULTS 类型强制转换，非法值回默认。
            _normalize_config(cfg)
            # 存量版本号：v1→v2→v3 迁移链的判定依据，须在下面 setdefault
            # 补当前版本之前读取。缺失该键的旧配置视为 v1；键存在但
            # 解析失败时（如 "2.0"、"abc"、None）不得误判为 v1——按
            # “无法确定版本”处理，跳过破坏性迁移（见下），只记 warning。
            if "config_version" not in j:
                _stored_version = 1
                _version_known = True
                _version_missing = True
            else:
                _stored_version = parse_config_version(j.get("config_version"))
                _version_known = _stored_version is not None
                _version_missing = False
            # 旧配置没有版本号时补当前版本，后续升级按版本号迁移。
            cfg.setdefault("config_version", CONFIG_VERSION)
            for k in list(cfg.keys()):
                if k in _DEPRECATED:
                    cfg.pop(k, None)
            removed = set(cfg.get("removed_ids", []))

            # 源列表：以内置为底（跳过被删除的），保留用户的启用/改名/改地址，
            # 再追加用户自定义源。
            saved = j.get("sources") if isinstance(j.get("sources"), list) else []
            removed = set(cfg.get("removed_ids", []))
            _retired_id = "bili" + "bili"
            cfg["sources"] = config_stages.merge_sources(
                DEFAULT_SOURCES, saved, removed, _normalize_source, _retired_id)
            cfg["removed_ids"] = sorted(removed)
            # 旧版本（单库/小数量）保存过的热门参数自动升级到深度爬取规模。
            # 只在版本迁移时跑一次（stored_version < 3）：低内存 NAS 用户
            # 有意设低的值，升级后不再被每重启一次就强制放大（P1-B3）。
            migrated = False
            _need_token_persist = False
            if _stored_version is not None and _stored_version < 3:
                try:
                    if int(cfg.get("hot_limit", 0)) <= 120 and int(DEFAULTS["hot_limit"]) > 120:
                        cfg["hot_limit"] = DEFAULTS["hot_limit"]; migrated = True
                    if int(cfg.get("hot_per_source", 0)) <= 40:
                        cfg["hot_per_source"] = DEFAULTS["hot_per_source"]; migrated = True
                    if not cfg.get("hot_pages_per_source"):
                        cfg["hot_pages_per_source"] = DEFAULTS["hot_pages_per_source"]; migrated = True
                except (TypeError, ValueError):
                    pass
            # 版本迁移只走 config_stages.migrate_versions 一处权威实现
            # （P1-B1：此前这里另有一份内联 v1→v2/v2→v3 翻转，与之重复，
            # 日志各打两遍，已删）。v1→v2 / v2→v3 的语义见该函数：
            # v1→v2 翻 fail-closed，v2→v3 翻回 fail-open；版本无法确定
            # 或高于当前版本时只警告，不重跑破坏性迁移。
            migration = config_stages.migrate_versions(
                cfg, j, stored_version=_stored_version,
                version_known=_version_known, version_missing=_version_missing,
                current_version=CONFIG_VERSION, log=_log)
            migrated = migrated or migration["migrated"]
            _acl_migrated = migration["acl_migrated"]
            _version_normalized = migration["version_normalized"]
            if migrated:
                _mig_keys = ("hot_limit", "hot_per_source", "hot_pages_per_source")
                if _acl_migrated:
                    _mig_keys += ("acl_default_visible", "acl_default_online",
                                  "acl_v2_auto", "config_version")
                if _version_normalized:
                    _mig_keys += ("config_version",)
                j.update({k: cfg[k] for k in _mig_keys})
                try:
                    # 走 _persist：先备份、再写临时文件 + 原子 rename。
                    # cfg 已含合并后的 sources 与迁移后的 hot_* 值，直接持久化它。
                    self._persist(cfg)
                except Exception as e:
                    _log.warning("config migration persist failed: %s: %s",
                                 type(e).__name__, e)
            import secrets
            import time as _time
            _need_token_persist = config_stages.maintain_admin_token(
                cfg, now=int(_time.time()),
                new_token=lambda: secrets.token_hex(32), log=_log)
            # load() 里落盘只在：文件本就不存在、刚从备份恢复，或刚生成了
            # 新令牌（P1-B10：新令牌只改内存不落盘时，重启后会再生成另一枚，
            # 用户手里那枚就失效了）。老令牌补打戳、过期旧令牌清理只改内存，
            # 等下一次 save() 再落盘——避免覆盖用户手改后待修复的配置文件。
            _token_is_new = not j.get("admin_token")
            if _need_token_persist and (_read_missing or self._restored_from_backup
                                        or _token_is_new):
                try:
                    self._persist(cfg, backup=False)
                except Exception as e:
                    _log.warning("admin token persist failed: %s: %s",
                                 type(e).__name__, e)
            self._cfg = cfg
            # load() 成功替换配置后代际号 +1（P1-B9）：手改 config.json
            # 后热路径缓存（如直连白名单）才能立即失效，否则要重启才生效。
            self._rev += 1
            try:
                self._mtime = _STATE.stat().st_mtime
            except FileNotFoundError:
                self._mtime = 0
                # 首次安装（state/config.json 尚不存在）：把合并后的默认配置落盘一次。
                # 否则干净安装后 status/管理页等依赖“文件存在”的路径会异常（上游 v0.2.45，issue #39）。
                try:
                    self._persist(cfg)
                    self._mtime = _STATE.stat().st_mtime
                except Exception:
                    _log.debug("load failed", exc_info=True)
                    pass

    def maybe_reload(self):
        """文件 mtime 变化时重载配置；同一秒内最多 stat 一次（节流）。

        热路径（搜索/媒体库每次请求都会经 enabled_sources/all_sources）此前
        每个请求都要 stat 一次；state 落在机械盘或网络卷时这层开销可感知。
        节流 1 秒：手动改 config.json 最多延迟 1 秒生效；管理页写入走
        save()（直接更新内存 + 落盘），不受节流影响。
        """
        now = _time.monotonic()
        if now - self._last_stat_check < _STAT_CHECK_INTERVAL:
            return
        self._last_stat_check = now
        try:
            mt = _STATE.stat().st_mtime
        except FileNotFoundError:
            return
        if mt != self._mtime:
            self.load()

    def _copy_current(self) -> dict:
        """Copy current config while caller holds _LOCK; avoids re-entering get()."""
        return json.loads(json.dumps(self._cfg))

    def get(self):
        with _LOCK:
            return self._copy_current()

    def read(self, key: str, default=None):
        """单键读取（热路径用）：不做整份配置的深拷贝。

        返回值：标量（bool/int/str/None）直接返回；list/dict/set 返回
        深拷贝（P2-13：旧文档称“直接引用”与实现不符——调用方原地改
        容器会污染内部配置，现文档与实现一致：容器一律深拷贝）。

        ``config.get().get(k, d)`` 每次都要把整份配置 json 往返一遍
        （实测约 370µs，随配置增大而变慢）。播放链路上 hls_race 每个请求
        要读 10 个开关，单这一层就白烧 3~4ms；本方法在锁内直接取键，
        约 0.5µs，快 3 个数量级。

        兼容：若 ``get()`` 被替换过（测试注入 / 外部插件打补丁），则沿用
        替换后的语义走慢路径，保证「读到的值」与原来完全一致。
        """
        getter = getattr(self, "get", None)
        if getter is not None and getattr(getter, "__func__", None) is not Config.get:
            try:
                return getter().get(key, default)
            except Exception:  # noqa: BLE001
                return default
        with _LOCK:
            cfg = self._cfg
        if cfg is None:
            return default
        value = cfg.get(key, default)
        return copy.deepcopy(value) if isinstance(value, (dict, list, set)) else value

    def read_many(self, *keys, default=None):
        """一次锁内读多个键，返回按 keys 顺序的元组（省重复加锁）。

        例：``a, b, c = config.read_many("a", "b", "c", default=False)``。
        """
        getter = getattr(self, "get", None)
        if getter is not None and getattr(getter, "__func__", None) is not Config.get:
            try:
                cfg = getter() or {}
            except Exception:  # noqa: BLE001
                cfg = {}
            return tuple(cfg.get(k, default) for k in keys)
        with _LOCK:
            cfg = self._cfg or {}
            out = []
            for k in keys:
                # P2-13：原先每键调两次 cfg.get（isinstance 判一次、取值一次），
                # 现只取一次。
                v = cfg.get(k, default)
                out.append(copy.deepcopy(v)
                           if isinstance(v, (dict, list, set)) else v)
            return tuple(out)

    def enabled_sources(self):
        self.maybe_reload()
        with _LOCK:
            return [dict(s) for s in self._cfg["sources"] if s.get("enabled")]

    def all_sources(self):
        self.maybe_reload()
        with _LOCK:
            return [dict(s) for s in self._cfg["sources"]]

    def set_sources(self, sources: list[dict]) -> bool:
        """整表替换资源站列表（导入订阅 / 批量维护用）。

        只动 sources 字段，其余配置不变；传空列表即清空
        （内置源要靠 restore_builtin() 找回）。
        """
        self.save({"sources": [dict(s) for s in (sources or [])]})
        return True

    def save(self, patch: dict):
        """Patch 指定键并落盘。返回 {"applied": [...], "ignored": [...]}（P1-B5）：
        未知键会被静默丢弃，调用方须把 ignored_keys 回显给用户，
        避免“保存成功但不生效”的假象。"""
        with _LOCK:
            # We already hold the global config lock; clone once without calling
            # the public getter's JSON round-trip deepcopy path.
            cfg = json.loads(json.dumps(self._cfg))
            applied = []
            ignored = []
            for k, v in patch.items():
                if k in cfg:
                    cfg[k] = v
                    applied.append(k)
                else:
                    ignored.append(k)
            # 用户显式改 acl 默认后，v2→v3 迁移不再自动翻（P1-B2）。
            if ("acl_default_visible" in patch
                    or "acl_default_online" in patch):
                cfg["acl_v2_auto"] = False
            # 直接改写令牌（非轮换路径）时同步刷新创建时间、清掉旧令牌：
            # 直接改写没有宽限期，优雅轮换请走 rotate_admin_token()。
            if "admin_token" in patch:
                new_tok = str(patch.get("admin_token") or "")
                if new_tok and new_tok != str(self._cfg.get("admin_token") or ""):
                    import time as _time
                    cfg["admin_token_created_at"] = int(_time.time())
                    cfg["admin_token_previous"] = ""
                    cfg["admin_token_previous_expires_at"] = 0
            # 中央类型归一化（P1-B4）：写入前按 DEFAULTS 类型强制转换。
            _normalize_config(cfg)
            self._persist(cfg)
            return {"applied": applied, "ignored": ignored}

    # ---- 管理令牌（admin_token 安全强化）----
    def admin_token_info(self, now=None):
        """令牌状态（掩码展示，不含原文），供管理页显示年龄/过期/宽限。"""
        import admin_auth
        with _LOCK:
            return admin_auth.token_info(json.loads(json.dumps(self._cfg)), now)

    def verify_admin_token(self, candidate: str, now=None):
        """校验候选令牌。返回 ``(是否通过, 原因)``，见 admin_auth.verify_token。
        首次校验通过时把 ``admin_setup_done`` 置 True（仅写一次），永久关闭
        登录卡的“生成令牌”首次取令牌入口。"""
        import admin_auth
        with _LOCK:
            ok, reason = admin_auth.verify_token(json.loads(json.dumps(self._cfg)), candidate, now)
            if ok and not self._cfg.get("admin_setup_done"):
                cfg = json.loads(json.dumps(self._cfg))
                cfg["admin_setup_done"] = True
                self._persist(cfg)
            return ok, reason

    def rotate_admin_token(self, now=None):
        """轮换管理令牌并返回 ``(新令牌原文, 令牌状态)``。

        当前令牌移入 ``admin_token_previous``，在宽限期
        （``admin_token_grace_hours``，默认 24 小时）内仍可登录；新令牌为
        256 bit。调用方须把新令牌原文**只展示一次**给用户保存（管理页），
        之后任何接口都不再返回原文。"""
        import admin_auth
        import time as _time
        with _LOCK:
            cfg = json.loads(json.dumps(self._cfg))
            now = int(_time.time()) if now is None else int(now)
            old = str(cfg.get("admin_token") or "")
            grace_hours = cfg.get("admin_token_grace_hours") or 0
            try:
                grace_hours = int(grace_hours)
            except (TypeError, ValueError):
                grace_hours = 0
            if old and grace_hours > 0:
                cfg["admin_token_previous"] = old
                cfg["admin_token_previous_expires_at"] = now + grace_hours * 3600
            else:
                cfg["admin_token_previous"] = ""
                cfg["admin_token_previous_expires_at"] = 0
            new_tok = admin_auth.new_token()
            cfg["admin_token"] = new_tok
            cfg["admin_token_created_at"] = now
            self._persist(cfg)
            return new_tok, admin_auth.token_info(cfg, now)

    def _persist(self, cfg: dict, backup: bool = True):
        """原子写配置（P1-B11）：跨进程文件锁 + 唯一临时文件名 + fsync。

        - 跨进程锁：多进程/多实例同时保存不再互相覆盖（原先只有进程内
          线程锁 `_LOCK`，跨进程无效）；
        - 唯一临时文件名：固定 `config.tmp` 会被并发写入互相覆盖；
        - fsync 文件与父目录：断电后最新写入不丢。
        失败时抛错，调用方决定是否回滚；主配置与写前备份都还完好。
        """
        _STATE.parent.mkdir(parents=True, exist_ok=True)
        try:
            import fcntl
        except ImportError:
            # Windows：无 fcntl，退回仅进程内锁（_LOCK 已由调用方持有）。
            self._persist_locked(cfg, backup=backup)
            return
        lock_path = _STATE.with_suffix(".lock")
        lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            self._persist_locked(cfg, backup=backup)
        finally:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(lock_fd)

    def _persist_locked(self, cfg: dict, backup: bool = True):
        # P0-6 写前备份：先把旧配置原样存一份，再写新文件。
        # 旧实现是写后备份——新文件一写坏，最新一份“备份”就是这份坏
        # 配置，连续几次保存后好备份全被轮换掉，等于没有回滚能力。
        # backup=False（load() 首次生成令牌的落盘）不备份：此时旧文件
        # 不存在或只是默认配置，不占备份名额。
        import secrets
        old_bytes = None
        if backup:
            try:
                if _STATE.is_file():
                    old_bytes = _STATE.read_bytes()
            except OSError:
                _log.debug("_persist read old config failed", exc_info=True)
                old_bytes = None
        tmp = _STATE.with_name(
            f"{_STATE.name}.tmp.{os.getpid()}.{secrets.token_hex(4)}")
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False, indent=2))
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        # 写前校验：临时文件必须能解析为 JSON dict，否则不替换主配置，
        # 旧配置与写前备份都还完好。
        try:
            _check = json.loads(tmp.read_text(encoding="utf-8"))
            if not isinstance(_check, dict):
                raise ValueError("config tmp is not a dict")
        except Exception:
            _log.error("config persist aborted: tmp file invalid, "
                       "keeping old config")
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        tmp.replace(_STATE)
        # fsync 父目录：rename 本身也要落盘，断电后新文件才不丢。
        try:
            dir_fd = os.open(_STATE.parent, os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            _log.debug("_persist dir fsync failed", exc_info=True)
        if backup and old_bytes is not None:
            _backup_bytes(old_bytes)
        self._cfg = cfg
        self._mtime = _STATE.stat().st_mtime
        self._rev += 1

    @property
    def revision(self) -> int:
        """配置代际号（load/save 成功后自增），供热路径缓存失效判断。"""
        return self._rev

    @staticmethod
    def make_custom_id(api: str) -> str:
        return "custom_" + hashlib.md5(api.strip().encode()).hexdigest()[:10]

    def add_source(self, name: str, api: str, enabled: bool = True,
                   standalone: bool = False) -> tuple[bool, str]:
        with _LOCK:
            cfg = self._copy_current()
            api = (api or "").strip()
            name = (name or "").strip()
            if not api.startswith(("http://", "https://")):
                return False, "API 地址需以 http(s):// 开头"
            # 入库归一（与 TVBox 导入路径 tvbox.classify_site 一致）：
            # 苹果 CMS 的 /at/xml 只作运行时兼容（providers.parse_cms_xml，
            # 供已入库的旧 /at/xml 源继续工作），新入库统一写成 /at/json，
            # 避免同一站点的 xml/json 两条记录并存。只改新入库这一条，
            # 已入库源的 api 不动。query（如采集站 token）原样保留。
            api = re.sub(r"/at/xml(?=/|$|\?)", "/at/json", api, flags=re.I)
            if not name:
                name = api.split("/")[2]
            sid = self.make_custom_id(api)
            norm = api.rstrip("/").lower()
            if any(s["id"] == sid or s.get("api", "").rstrip("/").lower() == norm
                   for s in cfg["sources"]):
                return False, "该资源站地址已存在"
            cfg["sources"].append(
                {"id": sid, "name": name, "api": api,
                 "enabled": bool(enabled), "standalone": bool(standalone),
                 "builtin": False})
            self._persist(cfg)
            return True, sid

    def import_idj_sources(self, sources: list[dict]) -> dict:
        """把 idj1 插件源注册进资源站列表，单一事实来源为 config.sources。"""
        with _LOCK:
            cfg = self._copy_current()
            existing = {s["id"] for s in cfg["sources"]}
            added, updated = [], 0
            for source in sources:
                sid = str(source.get("id") or "").strip()
                if not sid:
                    continue
                row = dict(source, id=sid, kind="idj", builtin=False,
                           standalone=False,
                           enabled=bool(source.get("enabled", True)))
                if sid in existing:
                    for i, old in enumerate(cfg["sources"]):
                        if old.get("id") == sid:
                            merged = dict(old)
                            merged.update({k: v for k, v in row.items()
                                           if k in ("name", "api", "_script_key",
                                                    "type", "adult", "permissions",
                                                    "settings", "kind")})
                            cfg["sources"][i] = merged
                            updated += 1
                            break
                    continue
                cfg["sources"].append(row)
                existing.add(sid)
                added.append(row.get("name") or sid)
            if added or updated:
                self._persist(cfg)
            return {"candidates": len(sources), "added": len(added),
                    "added_names": added, "updated": updated}

    # 移植上游 v0.2.69（CMS 源导入/导出：/v/api/ext/source/update 的后端）。
    def update_source(self, sid: str, name: str | None = None,
                      api: str | None = None) -> tuple[bool, str]:
        """编辑资源站的显示名称 / 订阅(API)链接。

        - 改名：任意源均可；空名回退为域名。
        - 改链接：仅自定义源（builtin=False）允许，内置源改链会破坏升级一致性，
          如需自定义请删除后按新地址添加。新地址须 http(s) 且不能与其它源重复。
        改 api 后该自定义源 id（由旧地址哈希生成）会一并重建为新地址的 id。"""
        with _LOCK:
            cfg = self._copy_current()
            target = next((s for s in cfg["sources"] if s["id"] == sid), None)
            if not target:
                return False, "源不存在"
            if name is not None:
                nm = str(name).strip()[:40]
                if not nm:
                    api0 = str(target.get("api", ""))
                    nm = api0.split("/")[2] if "://" in api0 else str(target.get("name", "资源站"))
                target["name"] = nm
            if api is not None:
                newapi = str(api).strip()
                if not newapi.startswith(("http://", "https://")):
                    return False, "API 地址需以 http(s):// 开头"
                if target.get("builtin"):
                    return False, "内置源不支持改链接，请删除后以自定义源重新添加"
                norm = newapi.rstrip("/").lower()
                if any(s["id"] != sid and
                       s.get("api", "").rstrip("/").lower() == norm
                       for s in cfg["sources"]):
                    return False, "该资源站地址已存在"
                new_id = self.make_custom_id(newapi)
                if any(s["id"] == new_id for s in cfg["sources"] if s["id"] != sid):
                    return False, "该资源站地址已存在"
                target["api"] = newapi
                target["id"] = new_id
                # 同步迁移该源的独立库/优先级等按 id 记录的配置
                pr = cfg.get("source_priority") or {}
                if sid in pr:
                    pr[new_id] = pr.pop(sid)
                sid = new_id
            self._persist(cfg)
            return True, sid

    def source_priorities(self) -> dict:
        with _LOCK:
            return dict(self._copy_current().get("source_priority") or {})

    def import_t4_sources(self, sources: list[dict]) -> dict:
        import t4
        with _LOCK:
            cfg = self._copy_current()
            existing = {s["id"] for s in cfg["sources"]}
            added, duplicate = [], 0
            for source in sources:
                sid = t4.source_id(source["api"], source.get("ext"))
                if sid in existing:
                    duplicate += 1
                    continue
                cfg["sources"].append(dict(
                    source, id=sid, kind="t4", builtin=False, standalone=False))
                existing.add(sid)
                added.append(source["name"])
            if added:
                self._persist(cfg)
            return {"candidates": len(sources), "added": len(added),
                    "added_names": added, "duplicate": duplicate}

    def set_source_priority(self, mapping: dict) -> tuple[bool, str]:
        """整体保存源优先级（id -> 整数权重），忽略未知源与非法值。"""
        with _LOCK:
            cfg = self._copy_current()
            valid = {s["id"] for s in cfg["sources"]}
            out = {}
            for k, v in (mapping or {}).items():
                if k in valid:
                    try:
                        out[k] = max(-100, min(100, int(v)))
                    except (TypeError, ValueError):
                        continue
            cfg["source_priority"] = out
            self._persist(cfg)
            return True, "ok"

    def set_subscription_proxy(self, proxy_url: str) -> tuple[bool, str]:
        """保存「订阅资源抓取」专用代理（空串=直连）。仅用于订阅配置/jar/DRPY脚本，
        不影响播放与搜索。仅接受 http(s)/socks5 URL 形态。"""
        from urllib.parse import urlparse
        p = (proxy_url or "").strip()
        if p:
            u = urlparse(p)
            if u.scheme not in ("http", "https", "socks5", "socks5h") or not u.hostname:
                return False, "代理地址格式应为 http://user:pass@host:port"
        with _LOCK:
            cfg = self._copy_current()
            cfg["subscription_proxy"] = p
            self._persist(cfg)
            return True, "ok"

    def set_source_proxy(self, proxy_url: str) -> tuple[bool, str]:
        """保存「资源站取源」专用代理（空串=直连），issue #30。
        仅用于搜索/分类/探测/详情；不影响订阅抓取与媒体播放。"""
        from urllib.parse import urlparse
        p = (proxy_url or "").strip()
        if p:
            u = urlparse(p)
            if u.scheme not in ("http", "https", "socks5", "socks5h") or not u.hostname:
                return False, "代理地址格式应为 http://user:pass@host:port"
        with _LOCK:
            cfg = self._copy_current()
            cfg["source_proxy"] = p
            self._persist(cfg)
            return True, "ok"

    def set_source_proxy_mode(self, mode: str) -> tuple[bool, str]:
        """设置资源站代理模式：off/on/auto。"""
        m = str(mode or "auto").strip().lower()
        if m not in ("off", "on", "auto"):
            return False, "模式须为 off/on/auto"
        with _LOCK:
            cfg = self._copy_current()
            cfg["source_proxy_mode"] = m
            self._persist(cfg)
            return True, "ok"

    def source_proxy_mode(self) -> str:
        try:
            m = str(self.get().get("source_proxy_mode") or "auto").strip().lower()
            return m if m in ("off", "on", "auto") else "auto"
        except Exception:
            _log.debug("source_proxy_mode failed", exc_info=True)
            return "auto"

    def main_ready_budget(self) -> float:
        """慢线起播预算（秒）：每次实时读配置并夹取 [0.8, 2.8]，非法值回落 2.4。

        配置加载是 DEFAULTS 深拷贝 + saved update，旧配置没有该键时
        自动取默认值 2.4，无需迁移。
        """
        try:
            return clamp_main_ready_budget(self.get().get(
                "main_ready_budget", MAIN_READY_BUDGET_DEFAULT))
        except Exception:
            _log.debug("main_ready_budget failed", exc_info=True)
            return MAIN_READY_BUDGET_DEFAULT

    def set_standalone(self, sid: str, on: bool) -> tuple[bool, str]:
        with _LOCK:
            cfg = self._copy_current()
            target = next((s for s in cfg["sources"] if s["id"] == sid), None)
            if not target:
                return False, "源不存在"
            if target.get("kind") == "t4" and on:
                return False, "T4 来源统一显示在「T4 选片」，无需逐插件建立独立库"
            target["standalone"] = bool(on)
            self._persist(cfg)
            return True, "ok"

    def pinned_lib_guids(self) -> set:
        with _LOCK:
            try:
                return set(self._copy_current().get("pinned_libs") or [])
            except TypeError:
                return set()

    def set_lib_pinned(self, guid: str, on: bool) -> tuple[bool, str]:
        """置顶/取消置顶某个虚拟媒体库（guid）。"""
        if not isinstance(guid, str) or not guid:
            return False, "guid 非法"
        with _LOCK:
            cfg = self._copy_current()
            cur = [g for g in (cfg.get("pinned_libs") or []) if isinstance(g, str)]
            if on:
                if guid not in cur:
                    cur.append(guid)
            else:
                cur = [g for g in cur if g != guid]
            cfg["pinned_libs"] = cur
            self._persist(cfg)
            return True, "ok"

    def set_loose_filter(self, sid: str, on: bool) -> tuple[bool, str]:
        """放宽正片（标题/备注噪音）过滤；分类层面的红线不受影响。"""
        with _LOCK:
            cfg = self._copy_current()
            target = next((s for s in cfg["sources"] if s["id"] == sid), None)
            if not target:
                return False, "源不存在"
            target["loose_filter"] = bool(on)
            self._persist(cfg)
            return True, "ok"

    # >>> PRIVATE:ADULT
    def set_adult(self, sid: str, on: bool) -> tuple[bool, str]:
        """允许该源独立库收录合规成年分类；硬红线（涉未成年/非自愿）不受影响。"""
        if not features.ADULT:
            return False, "当前构建不支持"
        with _LOCK:
            cfg = self._copy_current()
            target = next((s for s in cfg["sources"] if s["id"] == sid), None)
            if not target:
                return False, "源不存在"
            target["adult"] = bool(on)
            self._persist(cfg)
            return True, "ok"
    # <<< PRIVATE:ADULT

    def set_source_enabled(self, sid: str, enabled: bool) -> bool:
        """只改一个源的启用位（不动其它字段）。

        2026-11-13：探活判定失效后自动禁用用。用局部修改 + 落盘，
        避免调用方拿整份配置覆盖（并发下会丢其它人的改动）。
        """
        if not sid:
            return False
        with _LOCK:
            # 先深拷贝再改（P1-B12）：原地改 self._cfg 时 _persist 失败
            # 会导致内存已改、磁盘未改；并发读还可能读到半改状态。
            cfg = self._copy_current()
            for s in (cfg.get("sources") or []):
                if s.get("id") == sid:
                    if bool(s.get("enabled", True)) == bool(enabled):
                        return True
                    s["enabled"] = bool(enabled)
                    self._persist(cfg)
                    return True
        return False

    def set_sources_enabled(self, sids: list[str], enabled: bool) -> int:
        """批量改启用位，一次落盘（idj 插件批量启停用）。返回实际改动数。"""
        want = {str(s) for s in sids if str(s or "")}
        if not want:
            return 0
        changed = 0
        with _LOCK:
            cfg = self._copy_current()
            for s in (cfg.get("sources") or []):
                if s.get("id") in want \
                        and bool(s.get("enabled", True)) != bool(enabled):
                    s["enabled"] = bool(enabled)
                    changed += 1
            if changed:
                self._persist(cfg)
        return changed

    def clear_standalone(self, kind: str = "") -> int:
        """一键取消独立库标记（kind 非空时只清该类源）。返回清掉的个数。"""
        changed = 0
        with _LOCK:
            cfg = self._copy_current()
            for s in (cfg.get("sources") or []):
                if kind and str(s.get("kind") or "") != kind:
                    continue
                if s.get("standalone"):
                    s["standalone"] = False
                    changed += 1
            if changed:
                self._persist(cfg)
        return changed

    def remove_source(self, sid: str) -> tuple[bool, str]:
        with _LOCK:
            cfg = self._copy_current()
            target = next((s for s in cfg["sources"] if s["id"] == sid), None)
            if not target:
                return False, "源不存在"
            if target.get("builtin"):
                # 内置源不物理删除，标记移除（可在重置时恢复）
                if sid not in cfg["removed_ids"]:
                    cfg["removed_ids"].append(sid)
            cfg["sources"] = [s for s in cfg["sources"] if s["id"] != sid]
            self._persist(cfg)
        if str(target.get("kind") or "") == "idj":
            try:
                import idj as _idjmod
                key = str(target.get("_script_key") or "")
                if key:
                    _idjmod.remove_remote(key)
            except Exception:
                _log.debug("remove_source idj cleanup failed", exc_info=True)
        return True, "ok"

    def reset_all(self) -> tuple[bool, str]:
        """一键重置：所有设置回到默认，资源站列表清空（只剩内置源）。

        保留管理令牌相关字段（admin_token 等），否则重置后管理员进不来。
        """
        with _LOCK:
            # 深拷贝（P1-B14）：dict(DEFAULTS) 是浅拷贝，可变值会与
            # DEFAULTS 共用同一对象，改配置会污染默认模板。
            cfg = json.loads(json.dumps(DEFAULTS))
            _retired_id = "bili" + "bili"
            cfg["sources"] = [dict(s) for s in DEFAULT_SOURCES
                              if s.get("id") != _retired_id]
            cfg["removed_ids"] = []
            old = self._copy_current()
            # 保留全部令牌元数据与登录限流策略（P1-B14）：只重置 4 个字段
            # 会把宽限/最长年龄/限流阈值静默改回默认。
            for k in list(old.keys()):
                if k.startswith("admin_token") or k.startswith("admin_auth_"):
                    cfg[k] = copy.deepcopy(old[k])
            self._persist(cfg)
            self.load()
            return True, "ok"

    def remove_sources(self, api_keys: list[str]) -> list[str]:
        """按 api 精确删除源（不是禁用）。返回实际删掉的 api 列表。

        用于导入订阅后的「失效自动清理」与「风险源清理」。
        """
        want = {str(a or "").strip().rstrip("/").lower()
                for a in api_keys if str(a or "").strip()}
        if not want:
            return []
        removed: list[str] = []
        with _LOCK:
            # 先深拷贝再改（P1-B12）：原地改 self._cfg["sources"] 时
            # _persist 失败会导致内存已改、磁盘未改。
            cfg = self._copy_current()
            srcs = list(cfg.get("sources") or [])
            kept = []
            for s in srcs:
                api = str(s.get("api") or "").strip().rstrip("/").lower()
                if api in want:
                    removed.append(str(s.get("api") or ""))
                else:
                    kept.append(s)
            if removed:
                cfg["sources"] = kept
                self._persist(cfg)
        return removed

    def restore_builtin(self) -> tuple[bool, str]:
        with _LOCK:
            cfg = self._copy_current()
            cfg["removed_ids"] = []
            self._persist(cfg)
            self.load()
            return True, "ok"

    @staticmethod
    def normalize_keywords(raw) -> list[str]:
        """把逗号/换行/空白分隔的输入清洗成去重关键词列表。"""
        if isinstance(raw, str):
            parts = re.split(r"[,，、\n\r;；\s]+", raw)
        elif isinstance(raw, (list, tuple)):
            parts = []
            for item in raw:
                parts.extend(re.split(r"[,，、\n\r;；\s]+", str(item)))
        else:
            return []
        out, seen = [], set()
        for p in parts:
            k = p.strip()
            if k and k not in seen and len(k) <= 30:
                seen.add(k)
                out.append(k)
        return out

    def set_junk_keywords(self, raw) -> list[str]:
        kws = self.normalize_keywords(raw)
        self.save({"junk_keywords": kws})
        return kws

    def reset_junk_keywords(self) -> list[str]:
        self.save({"junk_keywords": list(JUNK_KEYWORDS)})
        return list(JUNK_KEYWORDS)

    def is_junk(self, title: str, remarks: str = "") -> bool:
        if not self._cfg.get("filter_junk", True):
            return False
        kws = self._cfg.get("junk_keywords", JUNK_KEYWORDS)
        hay = f"{title} {remarks}"
        return any(k and k in hay for k in kws)


config = Config()


# ---- 内存缓存预算：档位 → 四个缓存字节上限（MB）----
CACHE_BUDGET_PROFILES = {
    "standard": {
        "agg_cache_mb": 128,
        "playlist_cache_mb": 64,
        "hls_reg_cache_mb": 64,
        "poster_cache_mb": 64,
    },
    "low": {
        "agg_cache_mb": 32,
        "playlist_cache_mb": 16,
        "hls_reg_cache_mb": 16,
        "poster_cache_mb": 16,
    },
}
CACHE_BUDGET_KEYS = ("agg_cache_mb", "playlist_cache_mb",
                     "hls_reg_cache_mb", "poster_cache_mb")
# 单键硬边界（MB）：低于 8 会把缓存压成抖动源，高于 2048 没有实际意义。
CACHE_BUDGET_MIN_MB = 8
CACHE_BUDGET_MAX_MB = 2048


def clamp_cache_budget_mb(raw, default: int = 64) -> int:
    """把缓存预算值夹取到 [8, 2048] MB；非法值回落默认。"""
    try:
        val = int(float(raw))
    except (TypeError, ValueError):
        return default
    return max(CACHE_BUDGET_MIN_MB, min(CACHE_BUDGET_MAX_MB, val))


_TOTAL_RAM_MB: int | None = None


def _total_ram_mb() -> int:
    global _TOTAL_RAM_MB
    if _TOTAL_RAM_MB is None:
        try:
            for line in open("/proc/meminfo", encoding="utf-8"):
                if line.startswith("MemTotal:"):
                    _TOTAL_RAM_MB = int(line.split()[1]) // 1024
                    break
        except (OSError, ValueError, IndexError):
            _log.debug("meminfo read failed", exc_info=True)
        if _TOTAL_RAM_MB is None:
            _TOTAL_RAM_MB = 4096
    return _TOTAL_RAM_MB


def cache_budget_mb(key: str) -> int:
    """实时读取某缓存的字节预算（MB）。

    standard/low 档位用预置表；custom 档用同名的 _mb 配置键。
    未知档位回退 standard。热路径（每个缓存写条目）都会调用，只读标量，
    走 config.read 的锁内直取路径，不做整份配置深拷贝。"""
    if key not in CACHE_BUDGET_KEYS:
        key = "agg_cache_mb"
    profile = str(config.read("cache_budget_profile", "auto") or "auto")
    default = CACHE_BUDGET_PROFILES["standard"][key]
    if profile == "auto":
        # 小内存 NAS（≤1.5GB）自动 low 档：standard 合计约 320MB，
        # 叠加双 Node 进程在 512MB-1GB 机器上有 OOM 风险。
        profile = "low" if _total_ram_mb() <= 1536 else "standard"
    if profile == "custom":
        return clamp_cache_budget_mb(config.read(key, default), default)
    table = CACHE_BUDGET_PROFILES.get(profile) or CACHE_BUDGET_PROFILES["standard"]
    return int(table.get(key, default))


def cache_budget_bytes(key: str) -> int:
    """同 cache_budget_mb，返回字节数（淘汰循环直接比较用）。"""
    return cache_budget_mb(key) * 1024 * 1024
