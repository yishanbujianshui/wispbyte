/**
 * js-server  ——  Wispbyte / Huggingface Spaces 部署脚本
 *
 * 环境变量（推荐在 Wispbyte 控制台设置；环境变量优先于默认值）：
 *   UUID          用户 UUID（默认: 6b4f9eb4-f553-4ae6-9b14-014726ad33fb）
 *   DOMAIN        域名（默认: qianlianyueli.wispbyte.org）
 *   WSPATH        WebSocket 路径（默认: UUID 前 8 位）
 *   SUB_PATH      订阅路径（默认: qianlianyueli）
 *   NAME          节点名称（默认: wispbyte vless/trojan）
 *   PORT          容器内部监听端口（默认: 9656，Wispbyte 会自动注入；HuggingFace 设为 7860）
 *   CLIENT_PORT   订阅 URL 中暴露给客户端的端口（默认: 443；与 PORT 解耦，
 *                 适配反向代理/容器平台的 443→7860/9656 端口映射）
 *   MAX_CONN      最大并发 WebSocket 数（默认: 500）
 *   ALLOWED_ORIGINS  允许的 Origin，逗号分隔（留空=放行所有）
 *   LOG_LEVEL     debug | info | warn | error（默认: info）
 *
 * 性能调优（默认已启用，最影响带宽/延迟的两项是高水位线 + 连接复用）：
 *   WS_HIGH_WATER     WebSocketStream 写入高水位线（默认: 262144，即 256KB；原 16KB 太小）
 *   POOL_MAX_PER_KEY  每 host:port 空闲池上限（默认: 8）
 *   POOL_IDLE_MS      池内空闲 socket 存活时间（默认: 30000ms；0=关闭池）
 *   POOL_MAX_TOTAL    全局池上限（默认: 256）
 *   SOCK_SNDBUF       上游 socket send buffer（默认: 0=让 Node/OS 自动；Node ≥18.14 支持）
 *   BACKPRESSURE_HIGH 应用层背压：ws.bufferedAmount 超此值暂停上游读取（默认: 4MB）
 *   BACKPRESSURE_LOW  应用层背压恢复阈值（默认: 1MB）
 *   BUFFER_POOL_MAX   内部 BufferPool 单 class 容量上限（默认: 256）
 *
 * 自适应调优（保守自动降级，AUTO_TUNE=0 可关闭；默认开启）：
 *   AUTO_TUNE            自适应总开关（默认: 1；0=完全关闭，行为与改造前一致）
 *   ADAPTIVE_INTERVAL    决策周期 ms（默认: 5000）
 *   LAG_P99_REJECT_MS    event loop lag P99 超过此值拒绝新 WS（默认: 1000ms）
 *   LAG_P99_SHRINK_MS    event loop lag P99 超过此值收缩池/BufferPool（默认: 300ms）
 *   RSS_HIGH_RATIO       RSS/heapLimit 超过此值收缩资源（默认: 0.80）
 *   RSS_CRITICAL_RATIO   RSS/heapLimit 超过此值拒绝新连接+紧急清空池（默认: 0.92）
 *   POOL_HITRATE_GROW    连接池命中率低于此值自动增加 POOL_MAX_PER_KEY（默认: 0.20）
 *   POOL_EVICT_RATIO     连接池淘汰/获取比高于此值自动收缩 POOL_MAX_PER_KEY（默认: 0.30）
 *
 * 端点：
 *   GET /                  -> index.html 伪装页
 *   GET /{SUB_PATH}        -> Base64 编码的 VLESS + Trojan 订阅
 *   GET /health, /healthz  -> JSON 健康状态
 *   GET /metrics           -> Prometheus 文本指标
 *   WS  /{WSPATH}          -> VLESS / Trojan 隧道入口
 */

'use strict';

const http = require('http');
const fs = require('fs');
const axios = require('axios');
const net = require('net');
const path = require('path');
const crypto = require('crypto');
const { Buffer } = require('buffer');
const { WebSocket, createWebSocketStream } = require('ws');
const perf_hooks = require('perf_hooks');
const v8 = require('v8');

// ==================== 配置 ====================
const DEFAULT_UUID = '6b4f9eb4-f553-4ae6-9b14-014726ad33fb';

const CONFIG = {
  UUID:           (process.env.UUID || DEFAULT_UUID).trim(),
  DOMAIN:         (process.env.DOMAIN || 'qianlianyueli.wispbyte.org').trim(),
  SUB_PATH:       (process.env.SUB_PATH || 'qianlianyueli').trim(),
  NAME:           (process.env.NAME || 'wispbyte vless/trojan').trim(),
  PORT:           parseInt(process.env.PORT || '9656', 10),
  CLIENT_PORT:    parseInt(process.env.CLIENT_PORT || process.env.PORT || '443', 10),
  MAX_CONN:       parseInt(process.env.MAX_CONN || '500', 10),
  KEEPALIVE_MS:   parseInt(process.env.KEEPALIVE_MS || '30000', 10),
  MAX_MSG_SIZE:   parseInt(process.env.MAX_MSG_SIZE || (2 * 1024 * 1024), 10),
  DNS_CACHE_TTL:  parseInt(process.env.DNS_CACHE_TTL || '300000', 10),
  DNS_CACHE_MAX:  1000,
  SOCKET_TIMEOUT: 60000,
  ALLOWED_ORIGINS: process.env.ALLOWED_ORIGINS
    ? process.env.ALLOWED_ORIGINS.split(',').map(function (s) { return s.trim(); }).filter(Boolean)
    : null,
  LOG_LEVEL:      (process.env.LOG_LEVEL || 'info').toLowerCase(),

  // ===== 性能调优 =====
  WS_HIGH_WATER:     parseInt(process.env.WS_HIGH_WATER || (256 * 1024), 10),
  POOL_MAX_PER_KEY:  parseInt(process.env.POOL_MAX_PER_KEY || '8', 10),
  POOL_IDLE_MS:      parseInt(process.env.POOL_IDLE_MS || '30000', 10),
  POOL_MAX_TOTAL:    parseInt(process.env.POOL_MAX_TOTAL || '256', 10),
  SOCK_SNDBUF:       parseInt(process.env.SOCK_SNDBUF || '0', 10),
  BACKPRESSURE_HIGH: parseInt(process.env.BACKPRESSURE_HIGH || (4 * 1024 * 1024), 10),
  BACKPRESSURE_LOW:  parseInt(process.env.BACKPRESSURE_LOW  || (1 * 1024 * 1024), 10),
  BUFFER_POOL_MAX:   parseInt(process.env.BUFFER_POOL_MAX || '256', 10),

  // ===== 自适应调优 =====
  AUTO_TUNE:           parseInt(process.env.AUTO_TUNE || '1', 10),
  ADAPTIVE_INTERVAL:   parseInt(process.env.ADAPTIVE_INTERVAL || '5000', 10),
  LAG_P99_REJECT_MS:   parseInt(process.env.LAG_P99_REJECT_MS || '1000', 10),
  LAG_P99_SHRINK_MS:   parseInt(process.env.LAG_P99_SHRINK_MS || '300', 10),
  RSS_HIGH_RATIO:      parseFloat(process.env.RSS_HIGH_RATIO || '0.80'),
  RSS_CRITICAL_RATIO:  parseFloat(process.env.RSS_CRITICAL_RATIO || '0.92'),
  POOL_HITRATE_GROW:   parseFloat(process.env.POOL_HITRATE_GROW || '0.20'),
  POOL_EVICT_RATIO:    parseFloat(process.env.POOL_EVICT_RATIO || '0.30'),
};

CONFIG.WSPATH = (process.env.WSPATH || '').trim() || CONFIG.UUID.replace(/-/g, '').slice(0, 8);

const UUID_HEX = CONFIG.UUID.replace(/-/g, '');
if (UUID_HEX.length !== 32 || !/^[0-9a-fA-F]+$/.test(UUID_HEX)) {
  console.error('[FATAL] Invalid UUID, expected 32 hex chars');
  process.exit(1);
}

// ==================== 日志（带脱敏） ====================
const LOG_LEVELS = { debug: 0, info: 1, warn: 2, error: 3 };
const curLevel = LOG_LEVELS[CONFIG.LOG_LEVEL] != null ? LOG_LEVELS[CONFIG.LOG_LEVEL] : LOG_LEVELS.info;

function log(level) {
  const lv = LOG_LEVELS[level];
  if (lv === undefined || lv < curLevel) return;
  const tag = ({ debug: 'D', info: 'I', warn: 'W', error: 'E' })[level];
  const args = Array.prototype.slice.call(arguments, 1);
  const safe = args.map(function (a) {
    if (typeof a === 'string' && a.indexOf(CONFIG.UUID) !== -1) {
      return a.split(CONFIG.UUID).join(CONFIG.UUID.slice(0, 8) + '***');
    }
    return a;
  });
  console.log.apply(console, [new Date().toISOString() + ' [' + tag + ']'].concat(safe));
}

// ==================== ISP 信息 ====================
let ISP = 'Loading';
async function GetISP() {
  try {
    const res = await axios.get('https://api.ip.sb/geoip', { timeout: 5000 });
    const d = res.data || {};
    ISP = (d.country_code || 'XX') + '-' + (d.isp || 'Unknown');
    ISP = ISP.replace(/[^a-zA-Z0-9_-]/g, '_');
    log('info', 'ISP: ' + ISP);
  } catch (e) {
    ISP = 'Unknown';
    log('warn', 'GetISP failed: ' + e.message);
  }
}

// ==================== 轻量 Prometheus 指标 ====================
const M = {
  startTime: Date.now(),
  httpReq: 0, wsConn: 0, wsClosed: 0,
  vlessOk: 0, vlessFail: 0, trojanOk: 0, trojanFail: 0,
  dnsHit: 0, dnsMiss: 0, dnsFail: 0, upstreamErr: 0,
  // ===== 性能指标 =====
  poolHits: 0, poolMiss: 0, poolEvicted: 0, poolAcquired: 0,
  backpressurePauses: 0, backpressureResumes: 0,
  bytesIn: 0, bytesOut: 0,
  dnsMsSamples: [], // 每次 DoH 解析耗时（ms），用于滚动平均

  // ===== 自适应指标 =====
  elLagP50: 0, elLagP99: 0,
  rssMB: 0, heapUsedMB: 0, heapLimitMB: 0,
  bpAvgBuffered: 0, bpP50: 0, bpP95: 0, bpSamples: [],
  adaptiveReject: false,
  adaptiveBpHigh: 0, adaptiveBpLow: 0,
  adaptiveActions: { lag_reject: 0, mem_shrink: 0, mem_reject: 0, pool_grow: 0, pool_shrink: 0, bp_adjust: 0 },
  adaptiveResetAt: Date.now(),
};

function metricsText(activeConn) {
  const up = Math.floor((Date.now() - M.startTime) / 1000);
  const dnsAvg = M.dnsMsSamples.length
    ? (M.dnsMsSamples.reduce(function (a, b) { return a + b; }, 0) / M.dnsMsSamples.length).toFixed(2)
    : '0';
  return [
    '# HELP js_server_uptime_seconds 服务运行时长（秒）',
    'js_server_uptime_seconds ' + up,
    '# HELP js_server_http_requests_total HTTP 请求累计数',
    'js_server_http_requests_total ' + M.httpReq,
    '# HELP js_server_ws_connections_active 当前活跃 WebSocket 连接数',
    'js_server_ws_connections_active ' + activeConn,
    '# HELP js_server_ws_connections_total WebSocket 累计建立数',
    'js_server_ws_connections_total ' + M.wsConn,
    '# HELP js_server_ws_connections_closed_total WebSocket 累计关闭数',
    'js_server_ws_connections_closed_total ' + M.wsClosed,
    '# HELP js_server_vless_ok_total VLESS 协议握手成功数',
    'js_server_vless_ok_total ' + M.vlessOk,
    '# HELP js_server_vless_fail_total VLESS 协议握手失败数',
    'js_server_vless_fail_total ' + M.vlessFail,
    '# HELP js_server_trojan_ok_total Trojan 协议握手成功数',
    'js_server_trojan_ok_total ' + M.trojanOk,
    '# HELP js_server_trojan_fail_total Trojan 协议握手失败数',
    'js_server_trojan_fail_total ' + M.trojanFail,
    '# HELP js_server_dns_cache_hits_total DNS 缓存命中数',
    'js_server_dns_cache_hits_total ' + M.dnsHit,
    '# HELP js_server_dns_cache_misses_total DNS 缓存未命中数',
    'js_server_dns_cache_misses_total ' + M.dnsMiss,
    '# HELP js_server_dns_failures_total DNS 解析失败数',
    'js_server_dns_failures_total ' + M.dnsFail,
    '# HELP js_server_upstream_errors_total 上游连接错误数',
    'js_server_upstream_errors_total ' + M.upstreamErr,
    '# HELP js_server_pool_hits_total 上游连接池命中数',
    'js_server_pool_hits_total ' + M.poolHits,
    '# HELP js_server_pool_misses_total 上游连接池未命中数',
    'js_server_pool_misses_total ' + M.poolMiss,
    '# HELP js_server_pool_evicted_total 上游连接池淘汰数',
    'js_server_pool_evicted_total ' + M.poolEvicted,
    '# HELP js_server_pool_acquired_total 上游连接池获取数',
    'js_server_pool_acquired_total ' + M.poolAcquired,
    '# HELP js_server_backpressure_pauses_total 应用层背压暂停次数',
    'js_server_backpressure_pauses_total ' + M.backpressurePauses,
    '# HELP js_server_backpressure_resumes_total 应用层背压恢复次数',
    'js_server_backpressure_resumes_total ' + M.backpressureResumes,
    '# HELP js_server_bytes_in_total 上游入站字节总数',
    'js_server_bytes_in_total ' + M.bytesIn,
    '# HELP js_server_bytes_out_total WebSocket 出站字节总数',
    'js_server_bytes_out_total ' + M.bytesOut,
    '# HELP js_server_dns_avg_ms DNS 平均解析耗时（毫秒，滚动窗口）',
    'js_server_dns_avg_ms ' + dnsAvg,
    '# HELP js_server_pool_idle_size 连接池中空闲 socket 总数',
    'js_server_pool_idle_size ' + countPoolIdle(),
    // ===== 自适应指标 =====
    '# HELP js_server_event_loop_lag_p50_ms 事件循环滞后 P50（毫秒）',
    'js_server_event_loop_lag_p50_ms ' + M.elLagP50,
    '# HELP js_server_event_loop_lag_p99_ms 事件循环滞后 P99（毫秒）',
    'js_server_event_loop_lag_p99_ms ' + M.elLagP99,
    '# HELP js_server_rss_mb 进程常驻内存（MB）',
    'js_server_rss_mb ' + M.rssMB,
    '# HELP js_server_heap_used_mb V8 堆已用内存（MB）',
    'js_server_heap_used_mb ' + M.heapUsedMB,
    '# HELP js_server_heap_limit_mb V8 堆上限（MB）',
    'js_server_heap_limit_mb ' + M.heapLimitMB,
    '# HELP js_server_adaptive_reject_now 自适应是否正在拒绝新连接（0/1）',
    'js_server_adaptive_reject_now ' + (adaptiveRejectNow() ? 1 : 0),
    '# HELP js_server_adaptive_actions_total 自适应决策计数',
    'js_server_adaptive_actions_total{kind="滞后拒绝"} ' + M.adaptiveActions.lag_reject,
    'js_server_adaptive_actions_total{kind="内存收缩"} ' + M.adaptiveActions.mem_shrink,
    'js_server_adaptive_actions_total{kind="内存拒绝"} ' + M.adaptiveActions.mem_reject,
    'js_server_adaptive_actions_total{kind="池增长"} ' + M.adaptiveActions.pool_grow,
    'js_server_adaptive_actions_total{kind="池收缩"} ' + M.adaptiveActions.pool_shrink,
    'js_server_adaptive_actions_total{kind="背压阈值调整"} ' + M.adaptiveActions.bp_adjust,
    '# HELP js_server_bp_avg_buffered_bytes WebSocket 平均缓冲字节数',
    'js_server_bp_avg_buffered_bytes ' + M.bpAvgBuffered,
    '# HELP js_server_pool_max_per_key_current 当前每 host:port 连接池上限（AIMD 可调）',
    'js_server_pool_max_per_key_current ' + CONFIG.POOL_MAX_PER_KEY,
  ].join('\n') + '\n';
}

// ==================== BufferPool（按 size class 复用 Buffer） ====================
// 仅作为补充：Node stream 内部 buffer 仍由其管理；本池主要给业务路径使用
const BP_CLASSES = [4096, 16384, 65536, 262144];
const BP_STATS = { hit: 0, miss: 0, release: 0, dropped: 0 };
const bpBuckets = BP_CLASSES.map(function () { return []; });

function bpPickClass(n) {
  for (let i = 0; i < BP_CLASSES.length; i++) {
    if (n <= BP_CLASSES[i]) return i;
  }
  return BP_CLASSES.length - 1;
}

function bpAcquire(n) {
  const idx = bpPickClass(n);
  const bucket = bpBuckets[idx];
  if (bucket.length > 0) {
    BP_STATS.hit++;
    return bucket.pop();
  }
  BP_STATS.miss++;
  return Buffer.allocUnsafe(BP_CLASSES[idx]);
}

function bpRelease(buf) {
  if (!buf || !Buffer.isBuffer(buf)) return;
  const idx = bpPickClass(buf.length);
  const bucket = bpBuckets[idx];
  if (bucket.length >= CONFIG.BUFFER_POOL_MAX) {
    BP_STATS.dropped++;
    return;
  }
  BP_STATS.release++;
  bucket.push(buf);
}

// ==================== 上游连接复用池（减少 DNS + 握手 RTT） ====================
// key = host:port; entry = { idle: Socket[], lastUsed: number }
const upstreamPool = new Map();
let poolTotalIdle = 0; // 避免每次遍历 Map 求和
const IS_LINUX = process.platform === 'linux';

function poolKey(host, port) { return host + ':' + port; }

function poolAcquire(host, port) {
  if (CONFIG.POOL_IDLE_MS <= 0) { M.poolMiss++; return null; }
  const key = poolKey(host, port);
  const entry = upstreamPool.get(key);
  if (!entry || entry.idle.length === 0) { M.poolMiss++; return null; }
  const sock = entry.idle.shift();
  poolTotalIdle--;
  if (entry.idle.length === 0) upstreamPool.delete(key);
  // 健康检查：socket 必须 writable 且未 destroyed；不健康的 socket 要清理 idle 超时
  if (!sock || sock.destroyed || !sock.writable) {
    M.poolEvicted++;
    if (sock && sock.__poolTimer) { clearTimeout(sock.__poolTimer); sock.__poolTimer = null; }
    return null;
  }
  // 移除归还时挂的 idle 超时（连接被取走，不再需要超时）
  if (sock.__poolTimer) { clearTimeout(sock.__poolTimer); sock.__poolTimer = null; }
  M.poolHits++;
  M.poolAcquired++;
  log('debug', 'pool hit ' + key + ' (idle left=' + poolTotalIdle + ')');
  return sock;
}

function poolRelease(host, port, sock) {
  if (CONFIG.POOL_IDLE_MS <= 0) return;
  if (!sock || sock.destroyed || !sock.writable) return;
  if (poolTotalIdle >= CONFIG.POOL_MAX_TOTAL) {
    M.poolEvicted++;
    sock.destroy();
    return;
  }
  const key = poolKey(host, port);
  let entry = upstreamPool.get(key);
  if (!entry) { entry = { idle: [], lastUsed: Date.now() }; upstreamPool.set(key, entry); }
  if (entry.idle.length >= CONFIG.POOL_MAX_PER_KEY) {
    M.poolEvicted++;
    const old = entry.idle.shift();
    poolTotalIdle--;
    if (old && !old.destroyed) old.destroy();
  }
  entry.idle.push(sock);
  entry.lastUsed = Date.now();
  poolTotalIdle++;

  // idle 超时
  if (sock.__poolTimer) clearTimeout(sock.__poolTimer);
  sock.__poolTimer = setTimeout(function () {
    poolEvict(key, sock);
  }, CONFIG.POOL_IDLE_MS);
  // 不阻止进程退出（如果 server 关了不强留）
  if (sock.__poolTimer && sock.__poolTimer.unref) sock.__poolTimer.unref();

  // socket 出错时主动从池移除
  sock.__poolOnError = function () { poolEvict(key, sock); };
  sock.once('error', sock.__poolOnError);
  sock.once('close', function () { poolEvict(key, sock); });

  log('debug', 'pool release ' + key + ' (idle=' + poolTotalIdle + ')');
}

function poolEvict(key, sock) {
  const entry = upstreamPool.get(key);
  if (entry) {
    const i = entry.idle.indexOf(sock);
    if (i !== -1) {
      entry.idle.splice(i, 1);
      poolTotalIdle--;
      M.poolEvicted++;
    }
    if (entry.idle.length === 0) upstreamPool.delete(key);
  }
  if (sock.__poolTimer) { clearTimeout(sock.__poolTimer); sock.__poolTimer = null; }
  if (sock.__poolOnError) { sock.removeListener('error', sock.__poolOnError); sock.__poolOnError = null; }
  if (sock && !sock.destroyed) { try { sock.destroy(); } catch (e) {} }
}

function countPoolIdle() { return poolTotalIdle; }

function poolTrim() {
  // 全局硬上限保险（正常情况下 poolRelease 已经控制）
  if (poolTotalIdle > CONFIG.POOL_MAX_TOTAL) {
    for (const [key, entry] of upstreamPool) {
      while (entry.idle.length > 0 && poolTotalIdle > CONFIG.POOL_MAX_TOTAL) {
        const s = entry.idle.shift();
        poolTotalIdle--;
        M.poolEvicted++;
        if (s && !s.destroyed) { try { s.destroy(); } catch (e) {} }
      }
      if (entry.idle.length === 0) upstreamPool.delete(key);
    }
  }
}

// ==================== DNS（DoH + LRU 缓存） ====================
// Cloudflare DoH 优先，Google DoH 兜底
const DNS_SERVERS = [
  { url: 'https://cloudflare-dns.com/dns-query', name: 'cloudflare' },
  { url: 'https://dns.google/resolve',         name: 'google'    },
];
const dnsCache = new Map();

const IPV4_RE = /^(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/;
const MAX_HOST_LEN = 253;

function cacheGet(host) {
  const e = dnsCache.get(host);
  if (!e) return null;
  if (Date.now() - e.t > CONFIG.DNS_CACHE_TTL) { dnsCache.delete(host); return null; }
  dnsCache.delete(host); dnsCache.set(host, e);
  return e.ip;
}

function cacheSet(host, ip) {
  if (dnsCache.size >= CONFIG.DNS_CACHE_MAX) {
    const first = dnsCache.keys().next().value;
    if (first !== undefined) dnsCache.delete(first);
  }
  dnsCache.set(host, { ip: ip, t: Date.now() });
}

function resolveHost(host) {
  return new Promise(function (resolve, reject) {
    if (!host || typeof host !== 'string') return reject(new Error('empty host'));
    if (host.length > MAX_HOST_LEN) return reject(new Error('host too long'));
    if (IPV4_RE.test(host)) return resolve(host);

    const cached = cacheGet(host);
    if (cached) { M.dnsHit++; return resolve(cached); }
    M.dnsMiss++;

    const t0 = Date.now();
    let i = 0;
    function next() {
      if (i >= DNS_SERVERS.length) {
        M.dnsFail++;
        if (M.dnsMsSamples.length >= 20) M.dnsMsSamples.shift();
        M.dnsMsSamples.push(Date.now() - t0);
        return reject(new Error('dns fail ' + host));
      }
      const srv = DNS_SERVERS[i];
      const dnsQuery = srv.url + '?name=' + encodeURIComponent(host) + '&type=A';
      axios.get(dnsQuery, { timeout: 5000, headers: { 'Accept': 'application/dns-json' } })
        .then(function (r) {
          const ans = r.data && r.data.Answer;
          if (r.data && r.data.Status === 0 && Array.isArray(ans) && ans.length > 0) {
            const ip = ans.find(function (x) { return x.type === 1; });
            if (ip && IPV4_RE.test(ip.data)) {
              cacheSet(host, ip.data);
              if (M.dnsMsSamples.length >= 20) M.dnsMsSamples.shift();
              M.dnsMsSamples.push(Date.now() - t0);
              log('debug', 'dns via ' + srv.name + ': ' + host + ' -> ' + ip.data + ' (' + (Date.now() - t0) + 'ms)');
              return resolve(ip.data);
            }
          }
          i++; next();
        })
        .catch(function () {
          log('debug', 'dns ' + srv.name + ' failed for ' + host);
          i++; next();
        });
    }
    next();
  });
}

// ==================== HTTP 路由 ====================
const htmlFallback = '<!DOCTYPE html><html><body><h1>Hello</h1></body></html>';

function requestHandler(req, res) {
  M.httpReq++;
  const url = req.url || '/';

  if (url === '/' || url === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), function (err, content) {
      if (err) {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        return res.end(htmlFallback);
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(content);
    });
    return;
  }

  if (url === '/' + CONFIG.SUB_PATH) {
    const namePart = CONFIG.NAME ? (CONFIG.NAME + '-' + ISP) : ISP;
    const portPart = (CONFIG.CLIENT_PORT === 443 || CONFIG.CLIENT_PORT === 80)
      ? CONFIG.DOMAIN
      : CONFIG.DOMAIN + ':' + CONFIG.CLIENT_PORT;
    const vlessURL = 'vless://' + CONFIG.UUID + '@' + portPart +
      '?encryption=none&security=tls&sni=' + CONFIG.DOMAIN + '&fp=chrome&type=ws&host=' + CONFIG.DOMAIN +
      '&path=%2F' + CONFIG.WSPATH + '#' + encodeURIComponent(namePart);
    const trojanURL = 'trojan://' + CONFIG.UUID + '@' + portPart +
      '?security=tls&sni=' + CONFIG.DOMAIN + '&fp=chrome&type=ws&host=' + CONFIG.DOMAIN +
      '&path=%2F' + CONFIG.WSPATH + '#' + encodeURIComponent(namePart);
    const subscription = vlessURL + '\n' + trojanURL;
    const b64 = Buffer.from(subscription).toString('base64');
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(b64 + '\n');
    return;
  }

  if (url === '/health' || url === '/healthz') {
    const body = JSON.stringify({
      ok: true,
      isp: ISP,
      uptime: Math.floor((Date.now() - M.startTime) / 1000),
      active_conn: wss ? wss.clients.size : 0,
      uuid_fingerprint: CONFIG.UUID.slice(0, 4) + '****',
      ws_path: CONFIG.WSPATH,
      sub_path: CONFIG.SUB_PATH,
      listen_port: CONFIG.PORT,
      client_port: CONFIG.CLIENT_PORT,
      // ===== 性能状态 =====
      pool: {
        idle: countPoolIdle(),
        keys: upstreamPool.size,
        hits: M.poolHits,
        miss: M.poolMiss,
        evicted: M.poolEvicted,
      },
      backpressure: { pauses: M.backpressurePauses, resumes: M.backpressureResumes },
      bytes: { in: M.bytesIn, out: M.bytesOut },
      dns_avg_ms: M.dnsMsSamples.length
        ? +(M.dnsMsSamples.reduce(function (a, b) { return a + b; }, 0) / M.dnsMsSamples.length).toFixed(2)
        : 0,
      bp_high: CONFIG.BACKPRESSURE_HIGH,
      bp_low: CONFIG.BACKPRESSURE_LOW,
      ws_high_water: CONFIG.WS_HIGH_WATER,
      // ===== 自适应状态 =====
      adaptive: {
        enabled: adaptiveEnabled(),
        el_lag_p50_ms: M.elLagP50,
        el_lag_p99_ms: M.elLagP99,
        rss_mb: M.rssMB,
        heap_used_mb: M.heapUsedMB,
        heap_limit_mb: M.heapLimitMB,
        rss_ratio: M.heapLimitMB ? +(M.rssMB / M.heapLimitMB).toFixed(3) : 0,
        reject_now: adaptiveRejectNow(),
        pool_max_per_key: CONFIG.POOL_MAX_PER_KEY,
        bp_high: adaptiveBpHigh(),
        bp_low: adaptiveBpLow(),
        actions: M.adaptiveActions,
      },
    });
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(body);
    return;
  }

  if (url === '/metrics') {
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' });
    res.end(metricsText(wss ? wss.clients.size : 0));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not Found\n');
}

const httpServer = http.createServer(requestHandler);
httpServer.requestTimeout = 0;
httpServer.keepAliveTimeout = 65000;
httpServer.headersTimeout = 66000;

// ==================== VLESS 协议 ====================
// VLESS 请求格式:
//   ver(1) + uuid(16) + addonsLen(1) + addons(N) + cmd(1) + port(2) + ATYP(1) + addr(var)
// port 起始偏移 = 19 + addonsLen
function handleVlessConnection(ws, msg) {
  try {
    if (!Buffer.isBuffer(msg)) return false;
    if (msg.length < 19) return false;

    const VERSION = msg[0];
    if (VERSION !== 0) return false;

    const id = msg.slice(1, 17);
    for (let i = 0; i < 16; i++) {
      if (id[i] !== parseInt(UUID_HEX.substr(i * 2, 2), 16)) return false;
    }

    const addonsLen = msg[17];
    let i = 19 + addonsLen;
    if (msg.length < i + 3) return false;

    const port = msg.readUInt16BE(i); i += 2;
    if (port === 0 || port > 65535) return false;

    const ATYP = msg[i++];
    let host;
    if (ATYP === 1) {
      if (msg.length < i + 4) return false;
      host = msg[i] + '.' + msg[i + 1] + '.' + msg[i + 2] + '.' + msg[i + 3];
      i += 4;
    } else if (ATYP === 2) {
      if (msg.length < i + 1) return false;
      const hostLen = msg[i++];
      if (hostLen === 0 || hostLen > 255) return false;
      if (msg.length < i + hostLen) return false;
      try {
        host = new TextDecoder('utf-8', { fatal: true }).decode(msg.slice(i, i + hostLen));
      } catch (e) { return false; }
      i += hostLen;
    } else if (ATYP === 3) {
      if (msg.length < i + 16) return false;
      const parts = [];
      for (let k = 0; k < 16; k += 2) parts.push(msg.readUInt16BE(i + k).toString(16));
      host = parts.join(':');
      i += 16;
    } else {
      return false;
    }

    if (!safeSend(ws, Buffer.from([VERSION, 0]))) return false;

    const duplex = createWebSocketStream(ws, { highWaterMark: CONFIG.WS_HIGH_WATER });
    const payload = msg.slice(i);
    connectUpstream(host, port, payload, duplex, 'vless', ws);
    return true;
  } catch (e) {
    log('error', 'handleVless:', e.message);
    return false;
  }
}

// ==================== Trojan 协议 ====================
// Trojan 格式:
//   sha224_password_hex(56) + CRLF(2) + cmd(1) + ATYP(1) + addr(var) + port(2) + CRLF(2) [+ payload]
// 一次性计算 sha224 hex（兼容 UUID 原串与去掉连字符的 hex 串两种客户端实现），握手热路径不再算哈希
const TROJAN_HASHES = (function () {
  return [
    crypto.createHash('sha224').update(CONFIG.UUID).digest('hex'),
    crypto.createHash('sha224').update(UUID_HEX).digest('hex'),
  ];
})();

function trojanHashes() { return TROJAN_HASHES; }

function handleTrojanConnection(ws, msg) {
  try {
    if (!Buffer.isBuffer(msg)) return false;
    if (msg.length < 68) return false;

    const recv = msg.slice(0, 56).toString('utf8');
    const hashes = trojanHashes();
    if (hashes.indexOf(recv) === -1) { log('debug', 'trojan hash mismatch: recv=' + recv.slice(0, 8) + '...'); return false; }

    let o = 56;
    if (msg[o] !== 0x0d || msg[o + 1] !== 0x0a) return false;
    o += 2;

    if (o >= msg.length) return false;
    const cmd = msg[o++];
    if (cmd !== 0x01) return false;

    if (o >= msg.length) return false;
    const atyp = msg[o++];
    let host;
    if (atyp === 0x01) {
      if (msg.length < o + 4) return false;
      host = msg[o] + '.' + msg[o + 1] + '.' + msg[o + 2] + '.' + msg[o + 3];
      o += 4;
    } else if (atyp === 0x03) {
      if (o >= msg.length) return false;
      const hostLen = msg[o++];
      if (hostLen === 0 || hostLen > 255) return false;
      if (msg.length < o + hostLen) return false;
      host = msg.slice(o, o + hostLen).toString('utf8');
      o += hostLen;
    } else if (atyp === 0x04) {
      if (msg.length < o + 16) return false;
      const parts = [];
      for (let k = 0; k < 16; k += 2) parts.push(msg.readUInt16BE(o + k).toString(16));
      host = parts.join(':');
      o += 16;
    } else {
      return false;
    }

    if (msg.length < o + 2) return false;
    const port = msg.readUInt16BE(o);
    o += 2;
    if (port === 0 || port > 65535) return false;

    if (o + 2 <= msg.length && msg[o] === 0x0d && msg[o + 1] === 0x0a) o += 2;

    const duplex = createWebSocketStream(ws, { highWaterMark: CONFIG.WS_HIGH_WATER });
    const payload = msg.slice(o);
    // 仅记录协议字段与 host 长度/首字符指纹，不把完整域名写进日志
    log('debug', 'trojan cmd=' + cmd + ' atyp=' + atyp + ' host.len=' + host.length + ' host.fp=' + (host.charAt(0) || '?') + ' port=' + port);
    connectUpstream(host, port, payload, duplex, 'trojan', ws);
    return true;
  } catch (e) {
    log('error', 'handleTrojan:', e.message);
    return false;
  }
}

// ==================== 上游连接共享逻辑 ====================
function safeSend(ws, data) {
  try {
    ws.send(data, { binary: true });
    M.bytesOut += data.length;
    return true;
  } catch (e) {
    // 发送失败通常意味着 ws 已损坏；主动关闭避免连接泄漏
    log('debug', 'send err: ' + e.message);
    try { ws.close(1011, 'send err'); } catch (_e) {}
    return false;
  }
}

function onUpstreamError(label) {
  return function (err) {
    M.upstreamErr++;
    log('debug', label + ' upstream err: ' + (err.code || err.message));
  };
}

// 升级版双向 pipe：highWaterMark + 应用层背压（监控 ws.bufferedAmount）
function pipeBidirectional(duplex, socket, ws, host, port, label) {
  let upstreamPaused = false;
  const HIGH = adaptiveBpHigh();
  const LOW = adaptiveBpLow();
  const bpActive = ws && HIGH > 0 && HIGH > LOW;

  function tryPause() {
    if (!bpActive || upstreamPaused) return;
    if (!ws || ws.readyState !== 1) return;
    if (ws.bufferedAmount > HIGH) {
      upstreamPaused = true;
      M.backpressurePauses++;
      try { socket.pause(); } catch (e) {}
      log('debug', label + ' bp pause (buf=' + ws.bufferedAmount + ')');
    }
  }
  function tryResume() {
    if (!bpActive || !upstreamPaused) return;
    if (!ws || ws.readyState !== 1) return;
    if (ws.bufferedAmount < LOW) {
      upstreamPaused = false;
      M.backpressureResumes++;
      try { socket.resume(); } catch (e) {}
      log('debug', label + ' bp resume (buf=' + ws.bufferedAmount + ')');
    }
  }

  let bpTimer = null;
  if (bpActive) {
    ws.on('drain', tryResume);
    // 100ms 轮询补偿（drain 不是所有环境都会可靠触发）
    bpTimer = setInterval(function () {
      if (!upstreamPaused) tryPause(); else tryResume();
    }, 100);
    if (bpTimer.unref) bpTimer.unref();
  }

  function cleanup() {
    if (bpTimer) { clearInterval(bpTimer); bpTimer = null; }
    if (bpActive && ws) try { ws.removeListener('drain', tryResume); } catch (e) {}
    try { duplex.removeListener('error', onErr); } catch (e) {}
    try { socket.removeListener('error', onErr); } catch (e) {}
  }

  const onErr = function (err) {
    log('debug', label + ' pipe err: ' + ((err && (err.code || err.message)) || 'unknown'));
  };

  duplex.on('error', onErr);
  socket.on('error', onErr);

  // highWaterMark 调大后，pipe 一次能接受更多缓冲，写入 syscalls 合并
  socket.pipe(duplex, { highWaterMark: CONFIG.WS_HIGH_WATER });
  duplex.pipe(socket, { highWaterMark: CONFIG.WS_HIGH_WATER });

  socket.once('close', cleanup);
  duplex.once('close', cleanup);

  // duplex 关闭 → 终止上游 socket（WS 断开不归池：避免协议状态差异问题）
  duplex.once('close', function () {
    try { socket.destroy(); } catch (e) {}
  });

  // 上游自然结束（end）：试着归池（可能下次同 host:port 复用）
  socket.once('end', function () {
    try { socket.end(); } catch (e) {}
  });
  socket.once('close', function () {
    // socket 已经关了；剩下的 duplex 也会随之关闭
  });
}

// Socket 调优：尽量拉满单连接吞吐（Linux 平台可用的 hooks 都启用）
function tuneUpstreamSocket(sock) {
  try { sock.setNoDelay(true); } catch (e) {}
  try { sock.setTimeout(0); } catch (e) {} // 禁用 idle timeout（仅手动 destroy）
  if (CONFIG.KEEPALIVE_MS > 0) {
    try { sock.setKeepAlive(true, CONFIG.KEEPALIVE_MS); } catch (e) {}
  }
  // Node ≥18.14 才有 setSendBufferSize / setRecvBufferSize
  if (CONFIG.SOCK_SNDBUF > 0) {
    if (typeof sock.setSendBufferSize === 'function') {
      try { sock.setSendBufferSize(CONFIG.SOCK_SNDBUF); log('debug', 'sendBuf=' + CONFIG.SOCK_SNDBUF); } catch (e) {}
    } else if (IS_LINUX && sock._handle && typeof sock._handle.setSendBufferSize === 'function') {
      try { sock._handle.setSendBufferSize(CONFIG.SOCK_SNDBUF); } catch (e) {}
    }
  }
}

function connectUpstream(host, port, initialPayload, duplex, label, ws) {
  const onErr = onUpstreamError(label);

  function onConnect(sock, reused) {
    tuneUpstreamSocket(sock);
    // 字节计数（上游到本机的流量）
    sock.on('data', function (chunk) { M.bytesIn += chunk.length; });
    if (initialPayload && initialPayload.length > 0) sock.write(initialPayload);
    pipeBidirectional(duplex, sock, ws, host, port, label + (reused ? '(pooled)' : ''));
  }

  // 优先从池中取
  const reused = poolAcquire(host, port);
  if (reused) {
    try { onConnect(reused, true); }
    catch (e) {
      log('debug', label + ' pool reuse fail, fallback new: ' + e.message);
      try { reused.destroy(); } catch (_e) {}
      doConnectFresh(host, port, onErr, onConnect);
    }
    return;
  }

  doConnectFresh(host, port, onErr, onConnect);
}

function doConnectFresh(host, port, onErr, onConnect) {
  resolveHost(host).then(function (resolvedIP) {
    const sock = net.connect({ host: resolvedIP, port: port, timeout: CONFIG.SOCKET_TIMEOUT }, function () {
      try { onConnect(sock, false); } catch (e) { log('debug', 'onConnect err: ' + e.message); sock.destroy(); }
    });
    sock.on('error', onErr);
    sock.on('timeout', function () { M.upstreamErr++; sock.destroy(); });
  }).catch(function (err) {
    log('debug', 'dns fallback (' + host + '): ' + err.message);
    const sock = net.connect({ host: host, port: port, timeout: CONFIG.SOCKET_TIMEOUT }, function () {
      try { onConnect(sock, false); } catch (e) { log('debug', 'onConnect err: ' + e.message); sock.destroy(); }
    });
    sock.on('error', onErr);
    sock.on('timeout', function () { M.upstreamErr++; sock.destroy(); });
  });
}

// ==================== WebSocket ====================
const wss = new WebSocket.Server({
  server: httpServer,
  maxPayload: CONFIG.MAX_MSG_SIZE,
  perMessageDeflate: false,
});

function isOriginAllowed(req) {
  if (!CONFIG.ALLOWED_ORIGINS || CONFIG.ALLOWED_ORIGINS.length === 0) return true;
  const origin = req.headers.origin;
  if (!origin) return true;
  try {
    const host = new URL(origin).host;
    return CONFIG.ALLOWED_ORIGINS.some(function (a) { return host === a || host.endsWith('.' + a); });
  } catch (e) { return false; }
}

wss.on('connection', function (ws, req) {
  M.wsConn++;

  const url = req.url || '/';
  const pathOnly = url.split('?')[0];
  if (pathOnly !== '/' + CONFIG.WSPATH) {
    log('debug', 'WS reject path: ' + url);
    M.wsClosed++;
    try { ws.close(1008, 'Path not allowed'); } catch (e) {}
    return;
  }

  if (!isOriginAllowed(req)) {
    log('warn', 'WS reject origin: ' + req.headers.origin);
    M.wsClosed++;
    try { ws.close(1008, 'Origin not allowed'); } catch (e) {}
    return;
  }

  if (wss.clients.size > CONFIG.MAX_CONN) {
    log('warn', 'WS reject too many (' + wss.clients.size + '/' + CONFIG.MAX_CONN + ')');
    M.wsClosed++;
    try { ws.close(1013, 'Try again later'); } catch (e) {}
    return;
  }

  if (adaptiveRejectNow()) {
    log('warn', 'WS reject adaptive: lag=' + M.elLagP99 + 'ms rss=' + M.rssMB + 'MB');
    M.wsClosed++;
    try { ws.close(1013, 'Try again later'); } catch (e) {}
    return;
  }

  log('debug', 'WS open from ' + req.socket.remoteAddress + ', total=' + wss.clients.size);

  ws.on('close', function () { M.wsClosed++; });
  ws.on('error', function (err) { log('debug', 'WS err: ' + err.message); });

  ws.once('message', function (msg) {
    if (msg.length >= 18 && msg[0] === 0) {
      const id = msg.slice(1, 17);
      let vlessMatch = true;
      for (let i = 0; i < 16; i++) {
        if (id[i] !== parseInt(UUID_HEX.substr(i * 2, 2), 16)) { vlessMatch = false; break; }
      }
      if (vlessMatch) {
        if (handleVlessConnection(ws, msg)) { M.vlessOk++; return; }
        M.vlessFail++;
        try { ws.close(); } catch (e) {}
        return;
      }
    }
    if (handleTrojanConnection(ws, msg)) { M.trojanOk++; return; }
    M.trojanFail++;
    try { ws.close(); } catch (e) {}
  });
});

// ==================== 启动 ====================
// DNS 预热：启动后异步预解析几个常用域名，冷启动首包延迟
const DNS_WARMUP_HOSTS = [
  'www.apple.com', 'www.microsoft.com', 'www.cloudflare.com',
  'www.google.com', 'www.gstatic.com',
];
function dnsWarmup() {
  setTimeout(function () {
    for (const h of DNS_WARMUP_HOSTS) {
      resolveHost(h).then(function () { log('debug', 'warmup ok: ' + h); })
        .catch(function () { log('debug', 'warmup skip: ' + h); });
    }
  }, 5000);
}

// pool 裁剪定时器（周期性检查上限、超时）
function startPoolTrim() {
  setInterval(function () {
    try { poolTrim(); } catch (e) { log('debug', 'poolTrim err: ' + e.message); }
  }, 15000);
}

(async function () {
  await GetISP();
  httpServer.listen(CONFIG.PORT, '0.0.0.0', function () {
    console.log('=========================================');
    console.log(' js-server  running on port ' + CONFIG.PORT);
    console.log(' Listen port : ' + CONFIG.PORT + '   (internal)');
    console.log(' Client port : ' + CONFIG.CLIENT_PORT + '   (URL/external)');
    console.log(' UUID  prefix: ' + CONFIG.UUID.slice(0, 8) + '...');
    console.log(' WSPATH      : /' + CONFIG.WSPATH);
    console.log(' SUB_PATH    : /' + CONFIG.SUB_PATH);
    console.log(' DOMAIN      : ' + CONFIG.DOMAIN);
    console.log(' ISP         : ' + ISP);
    console.log('-----------------------------------------');
    console.log(' WS_HIGH_WATER   : ' + CONFIG.WS_HIGH_WATER + ' bytes');
    console.log(' POOL_MAX_PER_KEY: ' + CONFIG.POOL_MAX_PER_KEY + '   idle ' + CONFIG.POOL_IDLE_MS + 'ms');
    console.log(' POOL_MAX_TOTAL  : ' + CONFIG.POOL_MAX_TOTAL);
    console.log(' BACKPRESSURE    : high=' + CONFIG.BACKPRESSURE_HIGH + ' low=' + CONFIG.BACKPRESSURE_LOW);
    console.log(' SOCK_SNDBUF     : ' + (CONFIG.SOCK_SNDBUF > 0 ? CONFIG.SOCK_SNDBUF : 'auto'));
    console.log('-----------------------------------------');
    console.log(' ADAPTIVE        : ' + (CONFIG.AUTO_TUNE ? 'on' : 'off') + ' (interval=' + CONFIG.ADAPTIVE_INTERVAL + 'ms)');
    console.log(' LAG_REJECT      : ' + CONFIG.LAG_P99_REJECT_MS + 'ms   LAG_SHRINK=' + CONFIG.LAG_P99_SHRINK_MS + 'ms');
    console.log(' RSS_HIGH/CRIT   : ' + CONFIG.RSS_HIGH_RATIO + ' / ' + CONFIG.RSS_CRITICAL_RATIO);
    console.log('-----------------------------------------');
    console.log(' Health      : http://localhost:' + CONFIG.PORT + '/health');
    console.log(' Metrics     : http://localhost:' + CONFIG.PORT + '/metrics');
    console.log(' Subscription: http://localhost:' + CONFIG.PORT + '/' + CONFIG.SUB_PATH);
    console.log('=========================================');
    dnsWarmup();
    startPoolTrim();
    initAdaptive();
  });
  httpServer.on('error', function (err) {
    console.error('[FATAL] listen error: ' + err.message);
    process.exit(1);
  });
})();

// ==================== 自适应调优（保守自动降级） ====================
// 4 项自适应能力（全部可选，AUTO_TUNE=0 完全关闭；只降不升）：
//  1. event loop lag P99 超阈 → 拒绝新 WS / 收缩 BufferPool
//  2. RSS/heapLimit 超阈     → 收缩 BufferPool + 紧急清空 idle pool
//  3. 连接池命中率 < 20%      → AIMD 增加 POOL_MAX_PER_KEY（capped 16）
//  4. 背压阈值               → 基于 ws.bufferedAmount P50/P95 现场值自适应
// 所有 function 声明会 hoist，pipeBidirectional 中引用安全。

let curBpHigh = CONFIG.BACKPRESSURE_HIGH;
let curBpLow = CONFIG.BACKPRESSURE_LOW;
let elMonitor = null;
const POOL_AUTO_MAX = 16; // AIMD 增长上限
const POOL_AUTO_MIN = 1;  // AIMD 收缩下限

function adaptiveEnabled() { return !!CONFIG.AUTO_TUNE; }
function adaptiveBpHigh() { return (adaptiveEnabled() && curBpHigh > 0) ? curBpHigh : CONFIG.BACKPRESSURE_HIGH; }
function adaptiveBpLow()  { return (adaptiveEnabled() && curBpLow > 0)  ? curBpLow  : CONFIG.BACKPRESSURE_LOW; }
function adaptiveRejectNow() { return adaptiveEnabled() && !!M.adaptiveReject; }

function adaptiveTrimPool() {
  for (const [key, entry] of upstreamPool) {
    while (entry.idle.length > 0) {
      const s = entry.idle.shift();
      poolTotalIdle--;
      M.poolEvicted++;
      if (s && !s.destroyed) { try { s.destroy(); } catch (e) {} }
    }
    upstreamPool.delete(key);
  }
}

function sampleBufferedAmount() {
  if (!adaptiveEnabled()) return;
  if (!wss || !wss.clients) return;
  let count = 0, sum = 0;
  for (const ws of wss.clients) {
    if (ws && ws.readyState === 1 && ws.bufferedAmount > 0) {
      M.bpSamples.push(ws.bufferedAmount);
      sum += ws.bufferedAmount;
      count++;
    }
  }
  if (count > 0) M.bpAvgBuffered = Math.floor(sum / count);
  if (M.bpSamples.length > 100) M.bpSamples = M.bpSamples.slice(-100);
}

function adaptiveTick() {
  if (!CONFIG.AUTO_TUNE) return;

  // 1. event loop lag（P50/P99，单位 ms）
  let lagP50 = 0, lagP99 = 0;
  if (elMonitor) {
    try {
      lagP50 = elMonitor.percentile(50) / 1e6;
      lagP99 = elMonitor.percentile(99) / 1e6;
      elMonitor.reset();
    } catch (e) { /* monitor 未就绪 */ }
  }
  M.elLagP50 = +lagP50.toFixed(2);
  M.elLagP99 = +lagP99.toFixed(2);

  // 2. 内存采样
  const mem = process.memoryUsage();
  const heap = v8.getHeapStatistics();
  M.rssMB = +(mem.rss / 1048576).toFixed(1);
  M.heapUsedMB = +(mem.heapUsed / 1048576).toFixed(1);
  M.heapLimitMB = +(heap.heap_size_limit / 1048576).toFixed(1);
  const rssRatio = M.heapLimitMB > 0 ? M.rssMB / M.heapLimitMB : 0;

  // 3. 决策：拒绝 / 收缩
  let needReject = false;

  if (M.elLagP99 > CONFIG.LAG_P99_REJECT_MS) {
    M.adaptiveActions.lag_reject++;
    needReject = true;
  } else if (M.elLagP99 > CONFIG.LAG_P99_SHRINK_MS && CONFIG.BUFFER_POOL_MAX > 8) {
    CONFIG.BUFFER_POOL_MAX = Math.max(8, Math.floor(CONFIG.BUFFER_POOL_MAX * 0.5));
    M.adaptiveActions.mem_shrink++;
  }

  if (rssRatio > CONFIG.RSS_CRITICAL_RATIO) {
    M.adaptiveActions.mem_reject++;
    adaptiveTrimPool();
    needReject = true;
  } else if (rssRatio > CONFIG.RSS_HIGH_RATIO) {
    if (CONFIG.BUFFER_POOL_MAX > 8) {
      CONFIG.BUFFER_POOL_MAX = Math.max(8, Math.floor(CONFIG.BUFFER_POOL_MAX * 0.5));
    }
    adaptiveTrimPool();
    M.adaptiveActions.mem_shrink++;
  }

  M.adaptiveReject = needReject;

  // 4. AIMD 调 POOL_MAX_PER_KEY（每 30s 决策一次，要求总样本 >= 50）
  const since = Date.now() - M.adaptiveResetAt;
  if (since > 30000 && (M.poolHits + M.poolMiss) >= 50) {
    const hitRate = M.poolHits / (M.poolHits + M.poolMiss);
    const evictRate = M.poolAcquired > 0 ? M.poolEvicted / M.poolAcquired : 0;

    if (hitRate < CONFIG.POOL_HITRATE_GROW && CONFIG.POOL_MAX_PER_KEY < POOL_AUTO_MAX) {
      CONFIG.POOL_MAX_PER_KEY += 1;
      M.adaptiveActions.pool_grow++;
    } else if (evictRate > CONFIG.POOL_EVICT_RATIO && CONFIG.POOL_MAX_PER_KEY > POOL_AUTO_MIN) {
      CONFIG.POOL_MAX_PER_KEY -= 1;
      M.adaptiveActions.pool_shrink++;
    }

    M.poolHits = 0;
    M.poolMiss = 0;
    M.poolEvicted = 0;
    M.poolAcquired = 0;
    M.adaptiveResetAt = Date.now();
  }

  // 5. 背压阈值自适应（需样本 >= 10 且需有 active 连接 >= 5）
  if (M.bpSamples.length >= 10 && wss && wss.clients && wss.clients.size >= 5) {
    const sorted = M.bpSamples.slice().sort(function (a, b) { return a - b; });
    const p50 = sorted[Math.floor(sorted.length * 0.5)];
    const p95 = sorted[Math.floor(sorted.length * 0.95)];
    const targetLow = Math.max(64 * 1024, Math.min(8 * 1024 * 1024, Math.floor(p50 * 2)));
    const targetHigh = Math.max(targetLow + 256 * 1024, Math.min(32 * 1024 * 1024, Math.floor(p95 * 1.5)));

    let changed = false;
    if (Math.abs(targetLow - curBpLow) > 64 * 1024) { curBpLow = targetLow; changed = true; }
    if (Math.abs(targetHigh - curBpHigh) > 256 * 1024) { curBpHigh = targetHigh; changed = true; }
    if (changed) {
      M.adaptiveBpHigh = curBpHigh;
      M.adaptiveBpLow = curBpLow;
      M.bpP50 = p50;
      M.bpP95 = p95;
      M.adaptiveActions.bp_adjust++;
    }
    M.bpSamples = [];
  }

  log('debug', 'adaptive tick: lag=' + M.elLagP99 + 'ms rss=' + M.rssMB + 'MB ratio=' + rssRatio.toFixed(3) + ' reject=' + needReject);
}

function initAdaptive() {
  if (!CONFIG.AUTO_TUNE) {
    log('info', 'adaptive: disabled');
    return;
  }
  try {
    elMonitor = perf_hooks.monitorEventLoopDelay({ resolution: 20 });
    elMonitor.enable();
  } catch (e) {
    log('warn', 'adaptive: monitorEventLoopDelay init failed: ' + e.message);
    elMonitor = null;
  }
  curBpHigh = CONFIG.BACKPRESSURE_HIGH;
  curBpLow = CONFIG.BACKPRESSURE_LOW;
  M.adaptiveBpHigh = curBpHigh;
  M.adaptiveBpLow = curBpLow;
  setInterval(adaptiveTick, CONFIG.ADAPTIVE_INTERVAL).unref();
  setInterval(sampleBufferedAmount, 10000).unref();
  log('info', 'adaptive: enabled (interval=' + CONFIG.ADAPTIVE_INTERVAL + 'ms lag_reject=' + CONFIG.LAG_P99_REJECT_MS + 'ms rss_crit=' + CONFIG.RSS_CRITICAL_RATIO + ')');
}

// ==================== 优雅关闭 ====================
let shuttingDown = false;
function shutdown(sig) {
  if (shuttingDown) return;
  shuttingDown = true;
  log('info', 'Received ' + sig + ', shutting down...');
  for (const ws of wss.clients) { try { ws.close(1001, 'Server shutting down'); } catch (e) {} }
  httpServer.close(function () { log('info', 'HTTP closed'); process.exit(0); });
  setTimeout(function () { console.error('[FATAL] Forced exit'); process.exit(1); }, 10000).unref();
}
process.on('SIGTERM', function () { shutdown('SIGTERM'); });
process.on('SIGINT',  function () { shutdown('SIGINT'); });

process.on('uncaughtException', function (err) { log('error', 'uncaughtException:', err); });
process.on('unhandledRejection', function (err) { log('error', 'unhandledRejection:', err); });