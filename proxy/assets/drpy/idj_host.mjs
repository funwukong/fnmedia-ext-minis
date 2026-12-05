// idj_host.mjs —— idj1 插件（.idjplugin / manifest+entry.js）的 Node 宿主。
//
// 由 sidecar.mjs 在 site.engine == "idj" 时分流调用。实现 idj1 spec 的 host.*
// （http/html/crypto/codec/m3u8/storage/settings/error/log），复用 Node 内置模块。
// 插件入口为单文件（export default 对象），经 PluginGlue 同类变换
// （export default → globalThis.__plugin）后在独立函数作用域执行。
import { createHash, createHmac, createCipheriv, createDecipheriv, publicEncrypt,
         constants as kC, randomBytes } from "node:crypto";
import { gunzipSync } from "node:zlib";
import { load as cheerioLoad } from "./node_vendor/cheerio.min.js";
import path from "node:path";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));

const plugins = new Map();      // key -> { plugin, script }
const storages = new Map();     // "plugin:<id>" -> Map
let nextNodeId = 1;

function hostError(code, message) {
  const e = new Error(String(message == null ? code : message));
  e.code = String(code);
  return e;
}

// ---------------- HTTP ----------------
const DEFAULT_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.5 Mobile/15E148 Safari/604.1";
const DEFAULT_ACCEPT = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8";

function checkAllowed(u, allowlist) {
  let url;
  try { url = new URL(String(u)); } catch { throw hostError("E_PARAM", "地址无效"); }
  if (url.protocol !== "https:" && url.protocol !== "http:") throw hostError("E_PARAM", "只允许 http(s)");
  if (url.username || url.password) throw hostError("E_PARAM", "网址不可携带凭证");
  const host = url.hostname.toLowerCase();
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(host) || host === "localhost"
      || host.endsWith(".local") || host.endsWith(".lan")
      || /^\[?[0-9a-f:]+\]?$/i.test(host)) {
    throw hostError("E_PERMISSION", "不允许直接访问 IP/本机：" + host);
  }
  if (url.port && !["80", "443"].includes(String(url.port))) {
    throw hostError("E_PERMISSION", "不允许非标准端口：" + host + ":" + url.port);
  }
  if (Array.isArray(allowlist) && allowlist.length) {
    const ok = allowlist.some((p) => {
      const pat = String(p || "").trim().toLowerCase();
      if (!pat) return false;
      if (pat.startsWith("*.")) return host.endsWith(pat.slice(1)) && host.length > pat.length - 1;
      return host === pat;
    });
    if (!ok) throw hostError("E_PERMISSION", "域名未授权：" + host);
  }
  return url;
}

async function httpRequest(opts, _site) {
  const o = opts || {};
  const url = checkAllowed(o.url, o._allow);
  const method = String(o.method || "GET").toUpperCase();
  const headers = Object.assign({
    "User-Agent": DEFAULT_UA,
    "Accept": DEFAULT_ACCEPT,
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.7",
  }, o.headers || {});
  // 插件 cookie jar 自动带 Cookie（域匹配 + cookieShare 转发）
  if (!headers.Cookie && !headers.cookie) {
    const ck = cookieHeaderFor(url.href, _site);
    if (ck) headers.Cookie = ck;
  }
  let body = null;
  if (typeof o.body === "string" && o.body !== "") body = o.body;
  else if (o.data && method !== "GET") {
    const isJson = /json/i.test(String(headers["Content-Type"] || headers["content-type"] || ""));
    body = isJson ? JSON.stringify(o.data) : new URLSearchParams(o.data).toString();
    if (!isJson) headers["Content-Type"] = "application/x-www-form-urlencoded; charset=UTF-8";
  }
  const timeoutMs = Number(o.timeout || 15000);
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  let res;
  try {
    res = await fetch(url.href, { method, headers, body, redirect: "follow", signal: ctrl.signal });
  } catch (e) {
    clearTimeout(timer);
    if (e && e.name === "AbortError") throw hostError("E_TIMEOUT", "请求超时：" + url.host);
    throw hostError("E_NETWORK", "网络错误：" + (e && e.message || e));
  }
  clearTimeout(timer);
  const text = await res.text();
  const flat = {};
  const setCookies = (typeof res.headers.getSetCookie === "function")
    ? res.headers.getSetCookie() : [];
  res.headers.forEach((v, k) => { flat[k] = v; });
  if (setCookies.length) cookieJar.absorb(setCookies, res.url || url.href);
  let bodyOut = text;
  if (text && /json/i.test(String(res.headers.get("content-type") || "")) && method !== "HEAD") {
    try { bodyOut = JSON.parse(text); } catch (_) {}
  }
  return { status: res.status, url: res.url, headers: flat, body: bodyOut };
}

// ---------------- HTML（cheerio） ----------------
function makeNode($, el) {
  const find = $(el);
  return Object.freeze({
    text: () => (find.text() || "").replace(/[\s\u00A0\u3000]+/g, " ").trim(),
    html: () => find.html() || "",
    outerHtml: () => ($.html(el) != null ? $.html(el) : ""),
    attr: (k) => {
      const key = String(k);
      if (key.startsWith("abs:")) {
        const v = find.attr(key.slice(4));
        if (v == null) return "";
        try { return new URL(v, (el && el.baseURI) || "").href; } catch { return String(v); }
      }
      const v = find.attr(key);
      return v == null ? "" : String(v);
    },
    select: (q) => find.find(String(q)).toArray().map((e) => makeNode($, e)),
    selectFirst: (q) => {
      const f = find.find(String(q)).first();
      return f.length ? makeNode($, f.get(0)) : null;
    },
  });
}
// ---------------- Crypto / Codec / M3U8 ----------------
function hash(alg, data) {
  const a = String(alg || "md5").toLowerCase();
  if (!["md5", "sha1", "sha256", "sha512"].includes(a)) throw hostError("E_PARAM", "不支持的 hash: " + alg);
  return createHash(a).update(Buffer.from(String(data ?? ""), "utf8")).digest("hex");
}
function aesOp(o) {
  const op = String(o && o.op || "decrypt");
  const mode = String(o && o.mode || "cbc").toLowerCase();
  const key = Buffer.from(String(o && o.key || ""), "utf8");
  const ivRaw = o && o.iv != null ? String(o.iv) : "";
  const dataStr = String(o && o.data || "");
  const inEnc = String(o && o.in || (op === "encrypt" ? "utf8" : "base64"));
  const outEnc = String(o && o.out || (op === "encrypt" ? "base64" : "utf8"));
  const data = inEnc === "base64" ? Buffer.from(dataStr, "base64")
    : inEnc === "hex" ? Buffer.from(dataStr, "hex") : Buffer.from(dataStr, "utf8");
  const alg = key.length * 8;
  let iv;
  if (ivRaw) {
    iv = (ivRaw.length % 4 === 0 && /^[A-Za-z0-9+/=]+$/.test(ivRaw) && ivRaw.includes("="))
      ? Buffer.from(ivRaw, "base64") : Buffer.from(ivRaw, "utf8");
  } else iv = Buffer.alloc(mode === "ctr" || mode === "gcm" ? 16 : 16);
  try {
    const c = op === "encrypt" ? createCipheriv(`aes-${alg}-${mode}`, key, iv)
      : createDecipheriv(`aes-${alg}-${mode}`, key, iv);
    const out = c.update(data);
    return outEnc === "base64" ? out.toString("base64")
      : outEnc === "hex" ? out.toString("hex") : out.toString("utf8");
  } catch (e) {
    throw hostError("E_PARSE", "AES " + op + " 失败");
  }
}
function rsaOp(o) {
  try {
    const out = publicEncrypt({
      key: String(o && o.publicKeyPem || ""),
      padding: String(o && o.padding || "") === "oaep" ? kC.RSA_PKCS1_OAEP_PADDING : kC.RSA_PKCS1_PADDING,
    }, Buffer.from(String(o && o.data || ""), "utf8"));
    return out.toString("base64");
  } catch (e) {
    throw hostError("E_PARSE", "RSA 失败");
  }
}
function codecConvert(o) {
  const from = String(o && o.from || "utf8");
  const to = String(o && o.to || "hex");
  const d = String((o && o.data) ?? "");
  let buf;
  if (from === "base64") buf = Buffer.from(d, "base64");
  else if (from === "hex") buf = Buffer.from(d, "hex");
  else buf = Buffer.from(d, "utf8");
  if (to === "base64") return buf.toString("base64");
  if (to === "hex") return buf.toString("hex");
  return buf.toString("utf8");
}
function jsUnpacker(script) {
  const m = String(script || "").match(/eval\s*\(\s*function\s*\(\s*[^)]*\)\s*\{[\s\S]*?\}\s*\(\s*'([\s\S]*?)'\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*'([\s\S]*?)'\s*\.split\s*\(\s*'\|'\s*\)/);
  if (!m) return String(script || "");
  const a = parseInt(m[2], 10), c = parseInt(m[3], 10);
  const keys = m[4].split("|");
  if (!(a > 1 && a <= 62) || !(c >= 0 && c <= 200000)) return String(script || "");
  const digits = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
  const toBase = (n) => { if (n === 0) return "0"; let s = ""; let x = n; while (x > 0) { s = digits[x % a] + s; x = Math.floor(x / a); } return s; };
  const lookup = new Map();
  for (let i = 0; i < c; i++) { const k = toBase(i); lookup.set(k, keys[i] && keys[i] !== "" ? keys[i] : k); }
  return m[1].replace(/\b(\w+)\b/g, (w) => lookup.get(w) || w).replace(/\\'/g, "'");
}
function m3u8Parse(text, base) {
  const variants = [], segments = [];
  let key = null, pv = null, pd = null;
  const abs = (s) => { try { return base ? new URL(s.replace(/ /g, "%20"), base).href : s; } catch { return s; } };
  const attrs = (line) => {
    const out = {};
    for (const mm of String(line).matchAll(/([A-Z0-9-]+)=("[^"]*"|[^,]*)/g)) out[mm[1]] = mm[2].replace(/^"|"$/g, "");
    return out;
  };
  for (const raw of String(text || "").split("\n")) {
    const line = raw.trim();
    if (line.startsWith("#EXT-X-STREAM-INF:")) pv = attrs(line.slice(18));
    else if (line.startsWith("#EXTINF:")) pd = parseFloat(line.slice(8).split(",")[0]) || 0;
    else if (line.startsWith("#EXT-X-KEY:")) {
      const at = attrs(line.slice(11));
      key = { method: at.METHOD || "", uri: at.URI ? abs(at.URI) : "", iv: at.IV || "" };
    } else if (!line.startsWith("#") && line) {
      if (pv) { variants.push({ url: abs(line), bandwidth: parseInt(pv.BANDWIDTH || "0", 10) || 0, resolution: pv.RESOLUTION || "", name: pv.NAME || "" }); pv = null; }
      else { segments.push({ url: abs(line), duration: pd || 0 }); pd = null; }
    }
  }
  const out = { variants, segments };
  if (key) out.key = key;
  return out;
}
// ---------------- Cookie jar（per-plugin，落盘，域范围回发） ----------------
const cookieStatePath = path.join(HERE, "idj", "state", "cookies.json");
const cookieJarRaw = (() => {
  try { return JSON.parse(fs.readFileSync(cookieStatePath, "utf8")); }
  catch (_) { return {}; }
})();
const cookieJar = {
  _store: cookieJarRaw,          // { "<domain>": { "<name>": "<value>" } }
  _persist() {
    try {
      fs.mkdirSync(path.dirname(cookieStatePath), { recursive: true });
      fs.writeFileSync(cookieStatePath, JSON.stringify(this._store), "utf8");
    } catch (e) {
      process.stderr.write("[idj] cookie persist failed: " + String((e && e.message) || e) + "\n");
    }
  },
  domainOf(url) {
    try { return new URL(String(url)).hostname.toLowerCase(); } catch { return ""; }
  },
  match(host) {
    const h = String(host || "").toLowerCase();
    if (!h) return [];
    const out = [];
    for (const [dom, map] of Object.entries(this._store)) {
      if (dom === h || h.endsWith("." + dom)) {
        for (const [name, value] of Object.entries(map || {})) out.push(name + "=" + value);
      }
    }
    return out;
  },
  headerFor(url) {
    const host = this.domainOf(url);
    const arr = this.match(host);
    return arr.length ? arr.join("; ") : "";
  },
  get(url, name) {
    const host = this.domainOf(url);
    if (!name) {
      const out = {};
      for (const [dom, map] of Object.entries(this._store)) {
        if (dom === host || host.endsWith("." + dom)) Object.assign(out, map || {});
      }
      return out;
    }
    for (const [dom, map] of Object.entries(this._store)) {
      if ((dom === host || host.endsWith("." + dom)) && map && name in map) return map[name];
    }
    return null;
  },
  set(url, name, value) {
    const host = this.domainOf(url);
    if (!host || !name) return;
    if (name.includes(";") || name.includes("=") || String(value).includes(";")
        || name.trim().length === 0 || name.length > 128 || String(value).length > 4096) return;
    this._store[host] = this._store[host] || {};
    if (value === "" || value === null) delete this._store[host][name];
    else this._store[host][name] = String(value);
    this._persist();
  },
  absorb(setCookieHeaders, url) {
    const host = this.domainOf(url);
    if (!host || !Array.isArray(setCookieHeaders)) return;
    let changed = false;
    for (const raw of setCookieHeaders) {
      const first = String(raw || "").split(";")[0].trim();
      const eq = first.indexOf("=");
      if (eq <= 0) continue;
      const name = first.slice(0, eq).trim();
      let value = first.slice(eq + 1).trim();
      this._store[host] = this._store[host] || {};
      if (value === "") delete this._store[host][name];
      else { this._store[host][name] = value; changed = true; }
    }
    if (changed) this._persist();
  },
};

function cookieShareFor(url, site) {
  try {
    const perms = (site && site.cookieShare) ||
      ((site && site.permissions && site.permissions.cookieShare) || []);
    const u = new URL(String(url));
    const host = u.hostname.toLowerCase();
    let out = [];
    for (const rule of Array.isArray(perms) ? perms : []) {
      if (!rule || typeof rule !== "object") continue;
      const from = String(rule.from || "").toLowerCase().replace(/^\./, "");
      const to = (rule.to || []).map((x) => String(x).toLowerCase().replace(/^\./, ""));
      const names = (rule.names || []).map((x) => String(x));
      if (!from || !to.some((t) => host === t || host.endsWith("." + t))) continue;
      const jar = cookieJar._store[from] || {};
      for (const n of names) {
        if (jar[n] != null) out.push(n + "=" + jar[n]);
      }
    }
    return out.join("; ");
  } catch (_) { return ""; }
}

function cookieHeaderFor(url, site) {
  const own = cookieJar.headerFor(url);
  const share = cookieShareFor(url, site);
  return [own, share].filter(Boolean).join("; ");
}

function storageFor(site) {
  const id = "plugin:" + String(site.id || "default");
  if (!storages.has(id)) {
    const map = new Map();
    // 落盘：assets/drpy/idj/state/<sanitized-id>.json（进程重启保留，同插件 1MB 内）
    const name = String(site.id || "default").replace(/[^A-Za-z0-9_.-]/g, "_");
    const file = path.join(HERE, "idj", "state", name + ".json");
    try {
      const raw = fs.readFileSync(file, "utf8");
      const obj = JSON.parse(raw);
      if (obj && typeof obj === "object") {
        for (const k of Object.keys(obj)) map.set(k, obj[k]);
      }
    } catch (_) { /* 首次/损坏：空 KV */ }
    storages.set(id, { map, file });
  }
  return storages.get(id);
}
function storageSave(site, why) {
  try {
    const st = storageFor(site);
    fs.mkdirSync(path.dirname(st.file), { recursive: true });
    const dump = {};
    for (const [k, v] of st.map) {
      if (typeof v === "string" || typeof v === "number" || typeof v === "boolean" || v === null) {
        dump[k] = v;
      } else {
        try { dump[k] = JSON.stringify(v); } catch (_) {}
      }
    }
    fs.writeFileSync(st.file, JSON.stringify(dump), "utf8");
  } catch (e) {
    process.stderr.write("[idj] storage save failed: " + String(e && e.message || e) + "\n");
  }
}

// ---------------- 加载与调用 ----------------
function loadSource(source) {
  if (/^\s*import\s/m.test(source)) throw hostError("E_INSTALL", "插件不能使用 import");
  // 对齐 App PluginGlue：允许 export default 前有同行代码（混淆产物常见
  // `}export default {...`），首次出现即替换。
  const m = source.match(/export\s+default\s+/);
  if (!m) throw hostError("E_INSTALL", "入口文件必须 export default 一个对象");
  if ((source.match(/export\s+default\s+/g) || []).length > 1)
    throw hostError("E_INSTALL", "入口文件只能有一个 export default");
  return source.replace(/export\s+default\s+/, "globalThis.__plugin = ");
}

function makeHost(site) {
  const allow = (site.permissions && site.permissions.http) || [];
  const host = {
    version: { app: "fnmedia-ext", spec: "idj1" },
    has: (cap) => new Set(["http", "http.direct", "http.cookies", "cookie", "cookieShare",
      "html", "crypto.hash", "crypto.hmac", "crypto.aes", "crypto.rsa", "codec",
      "m3u8", "storage", "settings", "url"]).has(String(cap)),
    http: {
      request: (o) => httpRequest(Object.assign({}, o, { _allow: allow }), site),
      get: (url, o) => httpRequest(Object.assign({}, o, { url: String(url), _allow: allow }), site),
      post: (url, body, o) => httpRequest(Object.assign({}, o, { url: String(url), method: "POST", body, _allow: allow }), site),
      allowed: (url) => { try { checkAllowed(url, allow); return true; } catch { return false; } },
    },
    cookie: {
      get: (url, name) => {
        try { return cookieJar.get(String(url || ""), String(name == null ? "" : name)); }
        catch (e) { if (e && e.code) throw e; return null; }
      },
      set: (url, name, value) => {
        try { cookieJar.set(String(url || ""), String(name || ""), String(value == null ? "" : value)); }
        catch (e) { if (e && e.code) throw e; }
      },
    },
    html: {
      parse: (text, baseUrl) => {
        const $ = cheerioLoad(String(text == null ? "" : text), { baseURI: baseUrl || "" });
        return makeNode($, $.root().get(0));
      },
    },
    url: {
      resolve: (base, rel) => { try { return new URL(String(rel), base).href; } catch { return String(rel); } },
      encodeForm: (obj) => Object.keys(obj || {}).map((k) => encodeURIComponent(k) + "=" + encodeURIComponent(obj[k] == null ? "" : obj[k])).join("&"),
    },
    crypto: {
      md5: (s) => hash("md5", s),
      sha1: (s) => hash("sha1", s),
      sha256: (s) => hash("sha256", s),
      sha512: (s) => hash("sha512", s),
      hmac: (alg, key, data) => createHmac(String(alg || "sha256"), String(key == null ? "" : key)).update(String(data ?? "")).digest("hex"),
      aes: (o) => aesOp(o),
      rsa: (o) => rsaOp(o),
      randomHex: (n) => randomBytes(Math.min(Math.max(Number(n) || 16, 1), 1024)).toString("hex"),
    },
    codec: {
      base64Encode: (s, o) => codecConvert(Object.assign({}, o, { data: String(s), from: "utf8", to: "base64" })),
      base64Decode: (s, o) => codecConvert(Object.assign({}, o, { data: String(s), from: "base64", to: (o && o.to) || "utf8" })),
      hexEncode: (s, o) => codecConvert(Object.assign({}, o, { data: String(s), from: "utf8", to: "hex" })),
      convert: (s, from, to) => codecConvert({ data: String(s), from: String(from), to: String(to) }),
      gunzip: (b64) => { try { return gunzipSync(Buffer.from(String(b64), "base64")).toString("utf8"); } catch { throw hostError("E_PARSE", "gunzip 失败"); } },
      unpackPacker: (js) => jsUnpacker(js),
    },
    m3u8: { parse: (text, baseUrl) => m3u8Parse(text, baseUrl) },
    storage: {
      get: (k) => {
        const s = storageFor(site);
        const key = String(k);
        if (!s.map.has(key)) return null;
        const v = s.map.get(key);
        // 兼容字符串化存储：尝试还原 JSON
        if (typeof v === "string") {
          try { return JSON.parse(v); } catch (_) { return v; }
        }
        return v;
      },
      set: (k, v) => {
        const s = storageFor(site);
        const key = String(k);
        s.map.set(key, v === undefined ? null : v);
        storageSave(site, "set");
      },
      remove: (k) => {
        const s = storageFor(site);
        s.map.delete(String(k));
        storageSave(site, "remove");
      },
    },
    settings: (site.settings || {}) || {},
    error: hostError,
    log: (...a) => { try { process.stderr.write("[idj] " + a.map((x) => typeof x === "string" ? x : JSON.stringify(x)).join(" ") + "\n"); } catch (_) {} },
  };
  return host;
}

async function loadPlugin(site) {
  const script = String(site.script || site.ext || "");
  if (!script) throw hostError("E_INSTALL", "缺少插件脚本");
  const key = String(site.id || "default") + "::" + script;
  if (plugins.has(key)) return plugins.get(key);
  const candidate = path.isAbsolute(script) ? script : path.join(HERE, script);
  let source;
  try { source = fs.readFileSync(candidate, "utf8"); }
  catch { throw hostError("E_INSTALL", "插件脚本不存在: " + script); }
  const transformed = loadSource(source);
  const host = makeHost(site);
  const deepFreeze = (o) => {
    for (const k of Object.getOwnPropertyNames(o)) {
      const v = o[k];
      if (v && typeof v === "object" && !Object.isFrozen(v)) deepFreeze(v);
    }
    return Object.freeze(o);
  };
  deepFreeze(host);
  const runner = new Function("host", "console", `
    (function(){ 'use strict';
      ${transformed}
    })();
    return globalThis.__plugin;
  `);
  const plugin = runner(host, {
    log: (...a) => host.log(...a), info: (...a) => host.log(...a),
    warn: (...a) => host.log(...a), error: (...a) => host.log(...a),
  });
  delete globalThis.__plugin;
  delete globalThis.host;
  if (!plugin || typeof plugin !== "object") throw hostError("E_INSTALL", "插件未导出 default 对象");
  const rec = { plugin, script };
  plugins.set(key, rec);
  return rec;
}

// ---------------- 入口：sidecar handleRequest 分流调用 ----------------
// play() 返回的 streams 里剔除需要 App 原生代理操作的流（hlsKey/segmentDecrypt/
// drm/rewriteHosts/stripFakeHeader）。直链流才交还给 Python 层。
const UNSUPPORTED_PROXY_KEYS = ["stripFakeHeader", "hlsKey", "segmentDecrypt",
                                "drm", "rewriteHosts"];
function filterStreams(result) {
  if (!result || typeof result !== "object" || !Array.isArray(result.streams)) {
    return result;
  }
  const kept = result.streams.filter((st) => {
    const proxy = st && st.proxy;
    if (!proxy || typeof proxy !== "object") return true;
    return !UNSUPPORTED_PROXY_KEYS.some((k) => proxy[k] != null);
  });
  if (kept.length === result.streams.length) return result;
  const out = Object.assign({}, result, { streams: kept });
  return kept.length ? out : null; // 全部需代理处理 → 视为无可用流
}

export async function handleIdjRequest(req) {
  const site = req.site || {};
  const method = String(req.method || "");
  const args = Array.isArray(req.args) ? req.args : [];
  const rec = await loadPlugin(site);
  const fn = rec.plugin[method];
  if (typeof fn !== "function") {
    return { ok: false, code: "E_UNSUPPORTED", message: "插件未实现 " + method };
  }
  const arg = args.length ? args[0] : {};
  try {
    const result = await fn(arg);
    if (method === "play") {
      return { ok: true, result: filterStreams(result === undefined ? null : result) };
    }
    return { ok: true, result: result === undefined ? null : result };
  } catch (e) {
    return { ok: false, code: (e && e.code) || "E_INTERNAL", message: String((e && e.message) || e) };
  }
}
