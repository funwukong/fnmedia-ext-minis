# 红果引擎（内嵌第三方代码说明）

本目录内嵌了开源项目 **hongguo-web** 的服务端核心，用于红果短剧的
接口签名、CENC 解密与流服务，供「红果剧场」虚拟库使用。

- 上游仓库：https://github.com/sunnysky123/hongguo-web
- 内嵌版本：package.json version 1.4.1（2026-12-12 取自 main 分支）
- 许可：MIT（见同目录 LICENSE，版权归上游作者）
- 内嵌范围：`server/src/server.js` + `core/` + `service/` + `util/`
  + `server/config/config.json`（运行时配置模板，含 upstream 参数段；
  实际生效配置由 hongguo_engine.py 生成到 state/hongguo/config.json）
  （未包含前端 web/、启动器 launcher.js、main.js、自检 selftest.js）
- 本地补丁（均以「fnmedia-ext-minis 内嵌补丁」注释标明）：
  1. `core/keystore.js`：密钥/设备身份文件可由 `HONGGUO_KEYS_FILE`
     环境变量指定到 state 目录。
  2. `service/stream.js`：解密缓存增加字节上限
     `HONGGUO_CACHE_MAX_MB`（与原文件数上限同时生效）。
  3. `server.js`：`/latest`、`/browse` 首屏也走分页路径回
     `has_more/next_offset`（建库翻页靠它续页）。
- `embedded.js` 为本项目自写的内嵌入口（子进程启停由
  `proxy/hongguo_engine.py` 管理），不属于上游代码。

同步上游更新时：重新拷贝上述文件、重打三处补丁、跑
`node --check` 逐文件语法检查，再真机验证签名与播放。
