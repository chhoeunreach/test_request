import http from 'k6/http';
import { check, group, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// ================= FLEXIBLE ENV CONFIG =================
const BASE_URL = (__ENV.TARGET || 'https://fexretail.com').replace(/\/$/, '');
const MAX_VUS = parseInt(__ENV.VUS || '10', 10);
const DURATION = __ENV.DURATION || '45s';
const RAMP_UP = __ENV.RAMP_UP || '15s';
const THINK_MIN = parseFloat(__ENV.THINK_MIN || '1.0');
const THINK_MAX = parseFloat(__ENV.THINK_MAX || '2.5');
const TIMEOUT = __ENV.TIMEOUT || '25s';
const MAX_P95_MS = parseInt(__ENV.MAX_P95 || '20000', 10);
const MAX_ERR_RATE = parseFloat(__ENV.MAX_ERR || '0.35');
const ABORT_ON_FAIL = (__ENV.ABORT || 'true').toLowerCase() === 'true';
const MODE = (__ENV.MODE || 'crawl').toLowerCase(); // 'crawl' | 'single'
const SINGLE_PATH = __ENV.PATH || '/';
const OUT_FILE = __ENV.OUT || 'k6_report.json';
const MAX_PATHS = parseInt(__ENV.MAX_PATHS || '12', 10);

const FALLBACK_PATHS = [
  '/',
  '/pricing',
  '/documentation',
  '/loan-calculator',
  '/financial-analysis',
  '/partner-stores',
  '/login',
  '/c/contact-us',
];

const USER_AGENTS = [
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Safari/605.1.15',
  'Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1',
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0',
];

// ================= CUSTOM METRICS =================
const cacheHitRate = new Rate('cdn_cache_hit_rate');
const status403or429 = new Counter('blocked_403_or_429');
const status5xx = new Counter('server_5xx_errors');
const tlsOrTimeout = new Counter('timeout_or_network_errors');
const originLatency = new Trend('origin_dynamic_latency_ms', true);
const cachedLatency = new Trend('cdn_cached_latency_ms', true);

// Per-path trackers stored per VU are merged in handleSummary via tagged metrics
const pageDuration = new Trend('page_duration_ms', true);
const pageFailed = new Rate('page_failed_rate');
const pageCacheHit = new Rate('page_cache_hit_rate');

// ================= OPTIONS =================
export const options = {
  noConnectionReuse: false,
  batchPerHost: 4,
  stages: [
    { duration: RAMP_UP, target: Math.max(1, Math.ceil(MAX_VUS * 0.4)) },
    { duration: DURATION, target: MAX_VUS },
    { duration: '10s', target: 0 },
  ],
  thresholds: {
    http_req_failed: [
      { threshold: `rate<${MAX_ERR_RATE}`, abortOnFail: ABORT_ON_FAIL, delayAbortEval: '20s' },
    ],
    http_req_duration: [
      { threshold: `p(95)<${MAX_P95_MS}`, abortOnFail: ABORT_ON_FAIL, delayAbortEval: '20s' },
    ],
  },
};

function getHeaders(referer) {
  const h = {
    'User-Agent': USER_AGENTS[Math.floor(Math.random() * USER_AGENTS.length)],
    Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.9',
    'Accept-Encoding': 'gzip, deflate, br',
    'Sec-Fetch-Dest': 'document',
    'Sec-Fetch-Mode': 'navigate',
    'Sec-Fetch-Site': referer ? 'same-origin' : 'none',
    'Upgrade-Insecure-Requests': '1',
    Connection: 'keep-alive',
  };
  if (referer) h.Referer = referer;
  return h;
}

export function setup() {
  if (MODE === 'single') {
    console.log(`[Setup] Single-path mode -> ${BASE_URL}${SINGLE_PATH}`);
    return { paths: [SINGLE_PATH], seedStatus: 200 };
  }

  const res = http.get(BASE_URL, { headers: getHeaders(null), timeout: TIMEOUT });
  const discovered = new Set(['/']);

  if (res.status === 200 && res.body) {
    const hrefRegex = /href=["']([^"'#]+)["']/gi;
    let match;
    while ((match = hrefRegex.exec(res.body)) !== null) {
      let link = match[1].trim();
      if (!link || link.startsWith('mailto:') || link.startsWith('tel:') || link.startsWith('javascript:')) continue;
      if (link.startsWith(BASE_URL)) link = link.slice(BASE_URL.length) || '/';
      else if (!link.startsWith('/')) continue;
      if (/\.(png|jpg|jpeg|gif|svg|webp|css|js|ico|woff2?|ttf|pdf|zip)(\?.*)?$/i.test(link)) continue;
      discovered.add(link);
      if (discovered.size >= MAX_PATHS) break;
    }
  }

  const paths = discovered.size > 1 ? Array.from(discovered) : FALLBACK_PATHS;
  console.log(`[Setup] Seed=${res.status} | Mode=${MODE} | Target=${MAX_VUS} VUs | Paths(${paths.length}): ${paths.join(', ')}`);
  return { paths, seedStatus: res.status };
}

export default function (data) {
  const paths = data.paths || FALLBACK_PATHS;
  const path = paths[Math.floor(Math.random() * paths.length)];
  const url = `${BASE_URL}${path}`;
  const referer = Math.random() > 0.3 ? `${BASE_URL}/` : null;

  group('User Visit', () => {
    const res = http.get(url, {
      headers: getHeaders(referer),
      timeout: TIMEOUT,
      tags: { page: path },
    });

    const cacheStatus = (
      res.headers['X-Hcdn-Cache-Status'] ||
      res.headers['x-hcdn-cache-status'] ||
      res.headers['Cf-Cache-Status'] ||
      res.headers['cf-cache-status'] ||
      res.headers['X-Litespeed-Cache'] ||
      res.headers['x-litespeed-cache'] ||
      'DYNAMIC'
    ).toUpperCase();

    const isHit = cacheStatus === 'HIT';
    const isOk = res.status >= 200 && res.status < 400;

    cacheHitRate.add(isHit);
    pageCacheHit.add(isHit, { page: path });
    pageDuration.add(res.timings.duration, { page: path });
    pageFailed.add(!isOk, { page: path });

    if (isHit) cachedLatency.add(res.timings.duration);
    else originLatency.add(res.timings.duration);

    if (res.status === 403 || res.status === 429) status403or429.add(1);
    else if (res.status >= 500) status5xx.add(1);
    else if (res.status === 0) tlsOrTimeout.add(1);

    check(res, {
      'status is 200': (r) => r.status === 200,
      'not blocked (403/429)': (r) => r.status !== 403 && r.status !== 429,
      'not 5xx error': (r) => r.status < 500,
    });
  });

  const wait = THINK_MIN + Math.random() * Math.max(0, THINK_MAX - THINK_MIN);
  sleep(wait);
}

export function handleSummary(data) {
  const m = data.metrics;
  const dur = m.http_req_duration?.values || {};
  const fail = m.http_req_failed?.values || {};
  const hit = m.cdn_cache_hit_rate?.values || {};
  const reqs = m.http_reqs?.values || {};
  const orig = m.origin_dynamic_latency_ms?.values || {};
  const cach = m.cdn_cached_latency_ms?.values || {};

  // Build per-page summary from tagged metrics if present
  const pages = {};
  for (const [key, val] of Object.entries(m)) {
    const match = key.match(/^page_duration_ms\{page:(.+)\}$/);
    if (match) {
      const p = match[1];
      const v = val.values || {};
      const failKey = `page_failed_rate{page:${p}}`;
      const hitKey = `page_cache_hit_rate{page:${p}}`;
      pages[p] = {
        avg_ms: Number((v.avg || 0).toFixed(1)),
        p95_ms: Number((v['p(95)'] || 0).toFixed(1)),
        max_ms: Number((v.max || 0).toFixed(1)),
        err_pct: Number((((m[failKey]?.values?.rate) || 0) * 100).toFixed(1)),
        cache_hit_pct: Number((((m[hitKey]?.values?.rate) || 0) * 100).toFixed(1)),
      };
    }
  }

  const compact = {
    timestamp: new Date().toISOString(),
    target: BASE_URL,
    mode: MODE,
    max_vus: MAX_VUS,
    duration_stage: DURATION,
    total_requests: reqs.count || 0,
    rps: Number((reqs.rate || 0).toFixed(2)),
    error_rate_pct: Number(((fail.rate || 0) * 100).toFixed(2)),
    blocked_403_429: m.blocked_403_or_429?.values?.count || 0,
    server_5xx: m.server_5xx_errors?.values?.count || 0,
    network_or_timeout: m.timeout_or_network_errors?.values?.count || 0,
    cdn_cache_hit_pct: Number(((hit.rate || 0) * 100).toFixed(1)),
    latency_ms: {
      min: Number((dur.min || 0).toFixed(1)),
      avg: Number((dur.avg || 0).toFixed(1)),
      med: Number((dur.med || 0).toFixed(1)),
      p95: Number((dur['p(95)'] || 0).toFixed(1)),
      max: Number((dur.max || 0).toFixed(1)),
    },
    origin_avg_ms: Number((orig.avg || 0).toFixed(1)),
    cached_avg_ms: Number((cach.avg || 0).toFixed(1)),
    pages,
  };

  const out = {};
  out[OUT_FILE] = JSON.stringify(compact, null, 2);
  out.stdout = [
    '',
    '==========================================================',
    'K6 FLEX PRO v2 SUMMARY',
    '==========================================================',
    `Target / Mode      : ${compact.target} (${compact.mode})`,
    `Load               : ${compact.max_vus} VUs | ${compact.duration_stage}`,
    `Total Requests     : ${compact.total_requests} (${compact.rps} req/s)`,
    `Error Rate         : ${compact.error_rate_pct}% (403/429: ${compact.blocked_403_429} | 5xx: ${compact.server_5xx} | net/timeout: ${compact.network_or_timeout})`,
    `CDN Cache Hit Rate : ${compact.cdn_cache_hit_pct}% (cached avg: ${compact.cached_avg_ms}ms | origin avg: ${compact.origin_avg_ms}ms)`,
    '----------------------------------------------------------',
    `Latency (ms)       : min=${compact.latency_ms.min} | avg=${compact.latency_ms.avg} | med=${compact.latency_ms.med} | p95=${compact.latency_ms.p95} | max=${compact.latency_ms.max}`,
    `Saved JSON report  : ${OUT_FILE}`,
    '==========================================================',
    '',
  ].join('\n');
  return out;
}
