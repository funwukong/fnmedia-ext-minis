'use strict';
/**
 * fnmedia-ext-minis 内嵌入口：把 hongguo-web 服务端核心作为本机子进程运行。
 *
 * 与上游 launcher 的区别：不打开浏览器、不做单实例编排、不提供前端页面，
 * 只监听 127.0.0.1 内部端口，供 minis 的 hgdj 客户端调用。启停与健康
 * 检查由 Python 侧 hongguo_engine.py 负责。
 *
 * 环境变量（由 hongguo_engine.py 注入）：
 *   PORT / BIND_HOST          监听地址（默认 127.0.0.1:18099）
 *   HONGGUO_DATA_DIR          解密缓存根目录（其下 stream-cache/）
 *   HONGGUO_KEYS_FILE         密钥/设备身份文件（state 目录）
 *   HONGGUO_CONFIG            运行时 config.json 路径（state 目录）
 *   HONGGUO_CACHE_MAX_MB      解密缓存字节上限（MB，0=不限）
 *   HONGGUO_CACHE_MAX_FILES   解密缓存文件数上限
 *   RATE_PER_MIN              本地接口限流（次/分钟）
 */
const { Server } = require('./server/src/server');

async function main() {
  const host = process.env.BIND_HOST || '127.0.0.1';
  const port = parseInt(process.env.PORT || '18099', 10);
  const server = new Server();
  server.ensureBootstrap();
  await server.start(host, port);
  // Python 侧以这一行作为就绪信号（同时也会轮询 /health）
  console.log('HONGGUO_EMBEDDED_READY ' + host + ':' + port);

  let closing = false;
  const shutdown = (sig) => {
    if (closing) return;
    closing = true;
    console.log('HONGGUO_EMBEDDED_STOP ' + sig);
    try {
      if (server.httpServer) server.httpServer.close();
    } catch (e) { /* 忽略关闭异常，进程随即退出 */ }
    // 给进行中的响应一点收尾时间，超时强制退出
    setTimeout(() => process.exit(0), 1500).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((e) => {
  console.error('HONGGUO_EMBEDDED_FATAL ' + (e && e.message ? e.message : e));
  process.exit(1);
});
