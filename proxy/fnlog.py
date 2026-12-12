#!/usr/bin/env python3
"""fnmedia-ext 统一日志（P0）。

约定：
- 所有模块用 ``get_logger(__name__)``，日志名前缀统一为 ``fnmedia.``；
- 级别由环境变量 ``FNMEDIA_LOG_LEVEL`` 控制，默认 INFO；
- 默认只输出到 stderr（uvicorn / systemd journal 可直接收）；
  若 ``state/logs/`` 可写，再加一个按天轮转的文件 handler，
  文件写失败时静默回退到只输出 stderr，绝不因此影响启动；
- 禁止把 token / cookie / 完整播放地址记入日志，调用方只传
  脱敏后的源 id、域名、耗时、状态码 / 异常类型。
"""
from __future__ import annotations

import logging
import os
import re
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

_PREFIX = "fnmedia."
_DEFAULT_LEVEL = "INFO"
_CONFIGURED = False

# 敏感参数名（P1-D11）：日志里形如 token=xxx / api_key=xxx 的键值对一律掩码。
_SENSITIVE_RE = re.compile(
    r"(token|api[_-]?key|apikey|auth|authorization|password|passwd|secret"
    r"|cookie|session|sid|access[_-]?token)\s*=\s*[^&\s\"']+",
    re.IGNORECASE)
_URL_RE = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)


def _scrub_text(text: str) -> str:
    """脱敏一条日志文本：先去掉 URL 的 query/fragment（只留
    scheme://host/path），再掩码残留的敏感键值对。
    顺序不能反：掩码会引入 "<redacted>"，其中的 "<" 会截断 URL 正则的匹配，
    导致 query 剥不干净。签名直链与订阅 token 不会进日志文件。
    """

    def _strip_url(m: "re.Match[str]") -> str:
        url = m.group(0)
        try:
            parts = urlsplit(url)
            return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        except ValueError:
            return url

    text = _URL_RE.sub(_strip_url, text)
    return _SENSITIVE_RE.sub(
        lambda m: m.group(0).split("=", 1)[0] + "=<redacted>", text)


class _ScrubFilter(logging.Filter):
    """集中脱敏过滤器（P1-D11）：挂在根 logger 上，覆盖全部 handler 与
    全部模块（含 uvicorn/httpx 等第三方库的日志）。每条记录在格式化后
    脱敏一次；脱敏本身永不抛错（失败时放行原文）。"""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
            scrubbed = _scrub_text(msg)
            if scrubbed != msg:
                record.msg = scrubbed
                record.args = ()
        except Exception:
            pass
        return True


def get_logger(name: str) -> logging.Logger:
    """返回统一前缀的 logger；重复调用返回同一实例。"""
    name = name.removeprefix(_PREFIX)
    return logging.getLogger(f"{_PREFIX}{name}")


_WARN_SAMPLED: dict[str, list] = {}


def warn_sampled(logger: logging.Logger, key: str, msg: str, *args,
                 interval: float = 300.0) -> None:
    """降级类异常的采样 warning：同 key 每 interval 秒最多一条。

    全仓大量降级路径只记 debug（默认 INFO 不可见），等于静默降级；
    直接升 warning 又会被坏源刷屏。采样后首次必报、后续合并计数，
    排障时能看到「这条降级路径在持续触发」。
    """
    import time as _time
    now = _time.monotonic()
    slot = _WARN_SAMPLED.get(key)
    if slot is None:
        _WARN_SAMPLED[key] = [now, 0]
        logger.warning(msg, *args)
        return
    slot[1] += 1
    if now - slot[0] >= interval:
        logger.warning(msg + "（%ds 内另有 %d 次同类降级）",
                       *(args + (int(interval), slot[1])))
        slot[0] = now
        slot[1] = 0


def setup_logging(level: str | None = None) -> None:
    """配置根 logger（幂等）。只在进程入口调用一次。"""
    global _CONFIGURED
    if _CONFIGURED:
        return
    _CONFIGURED = True
    lvl = (level or os.environ.get("FNMEDIA_LOG_LEVEL") or _DEFAULT_LEVEL).upper()
    try:
        numeric = getattr(logging, lvl)
    except AttributeError:
        numeric = logging.INFO
    fmt = logging.Formatter(
        "%(asctime)s [fnmedia] %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    root = logging.getLogger()
    root.setLevel(numeric)
    root.addFilter(_ScrubFilter())
    if not root.handlers:
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(sh)
    # 文件日志：尽力而为，失败不影响启动。
    try:
        log_dir = Path(__file__).resolve().parent.parent / "state" / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        fh = TimedRotatingFileHandler(
            log_dir / "fnmedia-ext.log", when="midnight", backupCount=7,
            encoding="utf-8",
        )
        fh.setFormatter(fmt)
        root.addHandler(fh)
    except Exception:
        pass
