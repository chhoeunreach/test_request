import argparse
import asyncio
import json
import math
import random
import queue
import re
import socket
import sys
import threading
import time
import webbrowser
from collections import Counter
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import urljoin, urlparse

import aiohttp

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.0 Safari/605.1.15",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
]

HREF_RE = re.compile(r'href=["\']([^"\'#]+)["\']', re.IGNORECASE)
META_CSRF_RE = re.compile(
    r'<meta[^>]+name=["\']csrf-token["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE,
)


class EventHub:
    """Thread-safe pub/sub hub for the browser dashboard (SSE)."""

    MAX_QUEUE = 1000

    def __init__(self):
        self._subscribers: list[queue.Queue] = []
        self._lock = threading.Lock()

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=self.MAX_QUEUE)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def publish(self, event: str, data: dict) -> None:
        payload = f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
        with self._lock:
            dead = []
            for q in self._subscribers:
                try:
                    q.put_nowait(payload)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._subscribers.remove(q)


GUI_HTML = """<!doctype html>
<html><head><meta charset="utf-8">
<title>Shadow Users — Dashboard</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--line:#30363d;--txt:#e6edf3;--dim:#8b949e;--acc:#58a6ff;--ok:#3fb950;--warn:#d29922;--bad:#f85149}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.5 "Segoe UI",system-ui,sans-serif;padding:16px}
h1{font-size:18px;margin:0 0 2px}.sub{color:var(--dim);font-size:12px;margin-bottom:14px}
.row{display:flex;gap:10px;flex-wrap:wrap;margin-bottom:14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:10px 14px;min-width:120px}
.card .k{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.5px}
.card .v{font-size:20px;font-weight:600;margin-top:2px}
.bar{height:14px;background:#21262d;border-radius:7px;overflow:hidden;margin:6px 0 2px}
.bar i{display:block;height:100%;background:linear-gradient(90deg,var(--acc),var(--ok));width:0%;transition:width .4s}
.pctl{color:var(--dim);font-size:12px}
button{background:var(--bad);color:#fff;border:0;border-radius:6px;padding:8px 18px;font-size:14px;cursor:pointer;font-weight:600}
button:hover{filter:brightness(1.15)}
button:disabled{background:#3a3f44;cursor:default}
.log{background:#010409;border:1px solid var(--line);border-radius:8px;height:260px;overflow-y:auto;padding:8px 10px;font:12px/1.6 Consolas,monospace;white-space:pre-wrap;word-break:break-all}
.log .ok{color:var(--ok)}.log .bad{color:var(--bad)}.log .info{color:var(--acc)}.log .sys{color:var(--dim)}
section{margin-top:16px}
section h2{font-size:13px;text-transform:uppercase;letter-spacing:1px;color:var(--dim);margin:0 0 8px}
pre{background:#010409;border:1px solid var(--line);border-radius:8px;padding:12px;font:12px/1.6 Consolas,monospace;white-space:pre-wrap;word-break:break-all}
.badge{display:inline-block;padding:2px 10px;border-radius:10px;font-size:12px;font-weight:600;margin-left:8px;vertical-align:middle}
.badge.run{background:#1f6feb33;color:var(--acc)}.badge.stop{background:#d2992233;color:var(--warn)}.badge.done{background:#3fb95033;color:var(--ok)}
.hidden{display:none}
</style></head><body>
<h1>Shadow Virtual Users <span id="badge" class="badge run">STARTING</span></h1>
<div class="sub" id="target"></div>
<div class="row">
<div class="card"><div class="k">Completed</div><div class="v" id="c-completed">0</div></div>
<div class="card"><div class="k">RPS</div><div class="v" id="c-rps">0</div></div>
<div class="card"><div class="k">Fail %</div><div class="v" id="c-fail">0</div></div>
<div class="card"><div class="k">Elapsed</div><div class="v" id="c-el">0s</div></div>
<div class="card"><div class="k">Data</div><div class="v" id="c-data">0 MB</div></div>
<div class="card"><div class="k">Errors</div><div class="v" id="c-err">0</div></div>
</div>
<div class="bar"><i id="pbar"></i></div>
<div class="pctl"><span id="pct">0.0%</span> of <span id="total">0</span> actions</div>
<div class="row" style="margin-top:14px"><button id="stopbtn" onclick="doStop()">■ Stop Test</button></div>
<section><h2>Live Actions</h2><div class="log" id="log"></div></section>
<section id="repsec" class="hidden"><h2>Final Report</h2><pre id="report"></pre></section>
<section id="lmsec" class="hidden"><h2>LM Studio Analysis</h2><pre id="lmanalysis"></pre></section>
<script>
const logEl=document.getElementById('log');let stuck=false;
function esc(s){return String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
function line(cls,msg){
 const d=document.createElement('div');d.className=cls;d.textContent=msg;logEl.appendChild(d);
 while(logEl.children.length>300)logEl.removeChild(logEl.firstChild);
 if(!stuck)logEl.scrollTop=logEl.scrollHeight;
}
logEl.addEventListener('scroll',()=>{stuck=logEl.scrollTop+logEl.clientHeight<logEl.scrollHeight-30});
function setBadge(t,cls){const b=document.getElementById('badge');b.textContent=t;b.className='badge '+cls}
async function doStop(){
 const b=document.getElementById('stopbtn');b.disabled=true;b.textContent='Stopping...';
 try{await fetch('/stop',{method:'POST'})}catch(e){}
}
function fmt(n){return n>=1e6?(n/1e6).toFixed(2)+' MB':n>=1e3?(n/1e3).toFixed(1)+' KB':n+' B'}
function renderReport(r){
 document.getElementById('repsec').classList.remove('hidden');
 const L=r.latency_ms;
 document.getElementById('report').textContent=[
  'Target URL     : '+r.target_url,
  'Virtual Users  : '+r.virtual_users+' x '+r.loops_per_user+' loops',
  'Completed      : '+r.completed+' / '+r.target_total+' in '+r.duration_s+'s',
  'Throughput     : '+r.throughput_rps+' req/s ('+r.data_received_mb+' MB)',
  'Status Codes   : '+JSON.stringify(r.status_codes),
  'Errors         : '+JSON.stringify(r.errors)+' (fail '+r.failure_rate_pct+'%)',
  (r.aborted_reason?'STOPPED EARLY  : '+r.aborted_reason:'Completed fully'),
  'Top Paths      : '+JSON.stringify(r.top_paths),
  'Latency (ms)   : min='+L.min+' avg='+L.avg+' p50='+L.p50+' p95='+L.p95+' p99='+L.p99+' max='+L.max
 ].join('\\n');
}
function connect(){
 const es=new EventSource('/events');
 es.addEventListener('hello',e=>{const d=JSON.parse(e.data);document.getElementById('target').textContent=d.target||'';line('sys','Dashboard connected')});
 es.addEventListener('stats',e=>{const s=JSON.parse(e.data);
  document.getElementById('c-completed').textContent=s.completed;
  document.getElementById('c-rps').textContent=s.rps;
  document.getElementById('c-fail').textContent=(s.fail*100).toFixed(1);
  document.getElementById('c-el').textContent=s.elapsed.toFixed(1)+'s';
  document.getElementById('c-data').textContent=fmt(s.bytes);
  document.getElementById('c-err').textContent=s.errors;
  const pct=s.total?100*s.completed/s.total:0;
  document.getElementById('pbar').style.width=pct.toFixed(1)+'%';
  document.getElementById('pct').textContent=pct.toFixed(1)+'%';
 });
 es.addEventListener('phase',e=>{line('info',JSON.parse(e.data).msg)});
 es.addEventListener('action',e=>{const a=JSON.parse(e.data);line(a.ok?'ok':'bad',a.msg)});
 es.addEventListener('report',e=>renderReport(JSON.parse(e.data)));
 es.addEventListener('analysis',e=>{document.getElementById('lmsec').classList.remove('hidden');document.getElementById('lmanalysis').textContent=JSON.parse(e.data).text});
 es.addEventListener('finished',e=>{setBadge(JSON.parse(e.data).reason||'DONE','done');document.getElementById('stopbtn').disabled=true;document.getElementById('stopbtn').textContent='■ Finished';line('sys','Test finished')});
 es.onerror=()=>{setBadge('RECONNECTING','stop');es.close();setTimeout(connect,1500)};
}
connect();
</script></body></html>
"""


def _make_handler(hub: EventHub, stop_fn, target: str = ""):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # silence request logs
            pass

        def _send(self, code: int, body: bytes, ctype: str):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/":
                self._send(200, GUI_HTML.encode("utf-8"), "text/html; charset=utf-8")
            elif self.path == "/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                q = hub.subscribe()
                try:
                    # hello event first
                    try:
                        data = json.dumps({"target": target, "ts": time.time()})
                        self.wfile.write(
                            ("event: hello\ndata: " + data + "\n\n").encode("utf-8")
                        )
                        self.wfile.flush()
                    except Exception:
                        return
                    while True:
                        try:
                            payload = q.get(timeout=15)
                        except queue.Empty:
                            try:
                                self.wfile.write(b": keep-alive\n\n")
                                self.wfile.flush()
                            except Exception:
                                return
                            continue
                        try:
                            self.wfile.write(payload.encode("utf-8"))
                            self.wfile.flush()
                        except Exception:
                            return
                finally:
                    hub.unsubscribe(q)
            else:
                self._send(404, b"not found", "text/plain")

        def do_POST(self):
            if self.path == "/stop":
                stop_fn()
                self._send(200, b'{"ok": true}', "application/json")
            else:
                self._send(404, b"not found", "text/plain")

    return Handler


def start_gui(
    hub: EventHub,
    stop_event: asyncio.Event,
    loop: asyncio.AbstractEventLoop,
    port: int = 8765,
    open_browser: bool = True,
    target: str = "",
) -> str:
    """Start the dashboard HTTP server on a daemon thread. Returns the URL or '' on failure."""
    stop_fn = lambda: loop.call_soon_threadsafe(stop_event.set)  # noqa: E731
    server = None
    for candidate in range(port, port + 21):
        try:
            server = ThreadingHTTPServer(("127.0.0.1", candidate), _make_handler(hub, stop_fn, target))
            break
        except OSError:
            server = None
    if server is None:
        print("[GUI] Could not bind dashboard port, continuing without GUI")
        return ""
    url = f"http://127.0.0.1:{server.server_address[1]}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"[GUI] Dashboard: {url}")
    if open_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    return url


@dataclass
class Stats:
    total_target: int
    completed: int = 0
    bytes_received: int = 0
    status_codes: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)
    paths_hit: Counter = field(default_factory=Counter)
    latencies_ms: list[float] = field(default_factory=list)
    start_time: float = field(default_factory=time.perf_counter)
    aborted_reason: str = ""

    @property
    def error_count(self) -> int:
        return sum(self.errors.values())

    @property
    def bad_status_count(self) -> int:
        return sum(v for k, v in self.status_codes.items() if k >= 400)

    @property
    def elapsed(self) -> float:
        return max(time.perf_counter() - self.start_time, 1e-6)

    @property
    def failure_rate(self) -> float:
        if self.completed == 0:
            return 0.0
        return (self.error_count + self.bad_status_count) / self.completed

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        vals = sorted(self.latencies_ms)
        k = (len(vals) - 1) * (p / 100.0)
        f, c = math.floor(k), math.ceil(k)
        if f == c:
            return vals[int(k)]
        return vals[f] * (c - k) + vals[c] * (k - f)


def extract_internal_paths(html: str, base_url: str, max_links: int = 20) -> list[str]:
    """ស្រង់យក internal <a href> ពិតៗពី HTML"""
    parsed_base = urlparse(base_url)
    base_domain = parsed_base.netloc.lower()
    paths = {"/"}

    for raw_link in HREF_RE.findall(html):
        raw_link = raw_link.strip()
        if not raw_link or raw_link.startswith(("mailto:", "tel:", "javascript:")):
            continue
        full = urljoin(base_url, raw_link)
        p = urlparse(full)
        if p.netloc.lower() != base_domain:
            continue
        # រំលង static assets ធំៗ
        if p.path.lower().endswith(
            (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".css", ".js", ".ico", ".woff2", ".pdf")
        ):
            continue
        path = p.path or "/"
        if p.query:
            path = f"{path}?{p.query}"
        paths.add(path)
        if len(paths) >= max_links:
            break

    return sorted(paths)


def extract_csrf(html: str, cookies) -> Optional[str]:
    """ទាញយក CSRF Token ពី meta tag ឬ XSRF-TOKEN cookie"""
    m = META_CSRF_RE.search(html)
    if m:
        return m.group(1)
    if "XSRF-TOKEN" in cookies:
        return cookies["XSRF-TOKEN"].value
    return None


async def crawl_seed_paths(base_url: str, timeout_s: float) -> list[str]:
    """ចូលមើលទំព័រដើមម្តង ដើម្បីប្រមូល link ពិតៗ"""
    headers = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Connection": "keep-alive",
    }
    
    connector = aiohttp.TCPConnector(family=socket.AF_INET, limit=2)
    try:
        async with aiohttp.ClientSession(
            connector=connector, timeout=aiohttp.ClientTimeout(total=timeout_s)
        ) as session:
            async with session.get(base_url, headers=headers) as resp:
                if resp.status == 200:
                    html = await resp.text(errors="ignore")
                    paths = extract_internal_paths(html, base_url)
                    print(f"[Crawler] Found {len(paths)} real paths: {paths[:8]}")
                    return paths
                print(f"[Crawler] Seed returned HTTP {resp.status}, using ['/']")
    except Exception as exc:
        print(f"[Crawler] Seed check failed ({type(exc).__name__}), using ['/']")
    return ["/"]


async def lm_analyze(lm_url: str, report: dict) -> str:
    """ផ្ញើលទ្ធផលទៅ LM Studio ដើម្បីវិភាគ"""
    connector = aiohttp.TCPConnector(family=socket.AF_INET, limit=1)
    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            async with session.get(
                f"{lm_url.rstrip('/')}/models", timeout=aiohttp.ClientTimeout(total=4)
            ) as r:
                if r.status != 200:
                    return "[LM Studio unreachable]"
                models = (await r.json()).get("data", [])
                if not models:
                    return "[No model loaded in LM Studio]"
                model_id = models[0]["id"]

            payload = {
                "model": model_id,
                "messages": [
                    {"role": "system", "content": "Be technical, direct, and concise."},
                    {
                        "role": "user",
                        "content": (
                            "Analyze this virtual-user load test report in 4 short bullet points "
                            "(health, latency p50 vs p95/p99, bottleneck, next step):\n"
                            f"{json.dumps(report, indent=2)}"
                        ),
                    },
                ],
                "temperature": 0.2,
                "max_tokens": 500,
            }
            async with session.post(
                f"{lm_url.rstrip('/')}/chat/completions",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=90),
            ) as resp:
                if resp.status != 200:
                    return f"[LM Studio HTTP {resp.status}]"
                data = await resp.json()
                return data["choices"][0]["message"]["content"].strip()
    except Exception as exc:
        return f"[LM Studio analysis failed: {type(exc).__name__}]"


async def progress_reporter(
    stats: Stats, stop_event: asyncio.Event, hub: Optional[EventHub] = None
) -> None:
    while not stop_event.is_set():
        await asyncio.sleep(0.5)
        pct = (stats.completed / stats.total_target * 100) if stats.total_target else 0
        rps = stats.completed / stats.elapsed
        sys.stdout.write(
            f"\rProgress: {stats.completed}/{stats.total_target} ({pct:5.1f}%) | "
            f"RPS: {rps:5.1f} | Fail: {stats.failure_rate*100:4.1f}% | "
            f"Elapsed: {stats.elapsed:5.1f}s"
        )
        sys.stdout.flush()
        if hub is not None:
            hub.publish(
                "stats",
                {
                    "completed": stats.completed,
                    "total": stats.total_target,
                    "rps": round(rps, 1),
                    "fail": round(stats.failure_rate, 4),
                    "elapsed": round(stats.elapsed, 1),
                    "bytes": stats.bytes_received,
                    "errors": stats.error_count,
                },
            )


async def virtual_user(
    user_id: int,
    base_url: str,
    paths: list[str],
    args: argparse.Namespace,
    stats: Stats,
    stop_event: asyncio.Event,
    hub: Optional[EventHub] = None,
) -> None:
    headers = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Connection": "keep-alive",
    }
    connector = aiohttp.TCPConnector(family=socket.AF_INET, limit=2)
    timeout = aiohttp.ClientTimeout(total=args.timeout)

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        cookie_jar=aiohttp.CookieJar(),
    ) as session:
        csrf_token = None
        for _ in range(args.loops):
            if stop_event.is_set():
                break

            path = random.choice(paths)
            url = urljoin(base_url.rstrip("/") + "/", path.lstrip("/"))
            req_headers = dict(headers)
            if csrf_token:
                req_headers["X-CSRF-TOKEN"] = csrf_token

            t0 = time.perf_counter()
            ok = False
            status = 0
            err_name = ""
            ms = 0.0
            try:
                async with session.get(url, headers=req_headers) as resp:
                    raw = await resp.read()
                    ms = (time.perf_counter() - t0) * 1000.0
                    stats.latencies_ms.append(ms)
                    status = resp.status
                    stats.status_codes[resp.status] += 1
                    stats.bytes_received += len(raw)
                    stats.paths_hit[path] += 1
                    ok = resp.status < 400

                    # ចាប់យក CSRF Token ពី HTML ឬ Cookie
                    if resp.status == 200 and "text/html" in resp.headers.get("Content-Type", ""):
                        csrf_token = extract_csrf(raw.decode("utf-8", errors="ignore"), resp.cookies)
            except Exception as exc:
                stats.errors[type(exc).__name__] += 1
                err_name = type(exc).__name__
            finally:
                stats.completed += 1
                if hub is not None:
                    if ok:
                        msg = f"U{user_id} GET {path} -> {status} ({ms:.0f} ms)"
                    else:
                        msg = f"U{user_id} GET {path} -> FAILED ({err_name or status})"
                    hub.publish("action", {"ok": ok, "msg": msg})

            # Auto-Stop Circuit Breaker
            if (
                stats.completed >= args.min_samples
                and stats.failure_rate >= args.max_error_rate
            ):
                stats.aborted_reason = (
                    f"Circuit Breaker triggered: failure rate {stats.failure_rate*100:.1f}% "
                    f">= {args.max_error_rate*100:.1f}%"
                )
                stop_event.set()
                break

            if args.think_max > 0:
                await asyncio.sleep(random.uniform(args.think_min, args.think_max))


async def main(args: argparse.Namespace) -> None:
    base_url = args.url.rstrip("/")

    hub = EventHub()
    stop_event = asyncio.Event()
    if args.gui:
        start_gui(
            hub,
            stop_event,
            asyncio.get_running_loop(),
            port=args.gui_port,
            open_browser=not args.gui_no_open,
            target=base_url,
        )

    hub.publish("phase", {"msg": f"Target: {base_url}"})
    hub.publish("phase", {"msg": "Crawling seed paths..."})
    paths = await crawl_seed_paths(base_url, args.timeout)

    total_actions = args.users * args.loops
    stats = Stats(total_target=total_actions)
    reporter = asyncio.create_task(progress_reporter(stats, stop_event, hub))

    hub.publish("phase", {
        "msg": f"Spawning {args.users} virtual users ({args.loops} loops each = {total_actions} actions)"
    })
    print(
        f"Spawning {args.users} virtual users ({args.loops} loops each = {total_actions} actions) "
        f"| ramp={args.ramp_up}s | think={args.think_min}-{args.think_max}s"
    )

    tasks = []
    delay_step = args.ramp_up / args.users if args.users > 0 else 0.0
    for i in range(1, args.users + 1):
        if stop_event.is_set():
            break
        tasks.append(asyncio.create_task(
            virtual_user(i, base_url, paths, args, stats, stop_event, hub)
        ))
        if delay_step > 0:
            await asyncio.sleep(delay_step)

    await asyncio.gather(*tasks)
    stop_event.set()
    await reporter

    duration = stats.elapsed
    avg_ms = sum(stats.latencies_ms) / len(stats.latencies_ms) if stats.latencies_ms else 0.0
    report = {
        "target_url": base_url,
        "virtual_users": args.users,
        "loops_per_user": args.loops,
        "completed": stats.completed,
        "target_total": total_actions,
        "duration_s": round(duration, 2),
        "throughput_rps": round(stats.completed / duration, 2),
        "data_received_mb": round(stats.bytes_received / (1024 * 1024), 2),
        "status_codes": dict(sorted(stats.status_codes.items())),
        "errors": dict(stats.errors),
        "failure_rate_pct": round(stats.failure_rate * 100, 1),
        "aborted_reason": stats.aborted_reason,
        "top_paths": dict(stats.paths_hit.most_common(5)),
        "latency_ms": {
            "min": round(min(stats.latencies_ms), 1) if stats.latencies_ms else 0.0,
            "avg": round(avg_ms, 1),
            "p50": round(stats.percentile(50), 1),
            "p95": round(stats.percentile(95), 1),
            "p99": round(stats.percentile(99), 1),
            "max": round(max(stats.latencies_ms), 1) if stats.latencies_ms else 0.0,
        },
    }

    hub.publish("report", report)

    lat = report["latency_ms"]
    print("\n\n" + "=" * 58)
    print("SHADOW VIRTUAL USERS REPORT")
    print("=" * 58)
    print(f"Target URL        : {report['target_url']}")
    print(f"Virtual Users     : {report['virtual_users']} x {report['loops_per_user']} loops")
    print(f"Completed         : {report['completed']} / {report['target_total']} in {report['duration_s']}s")
    print(f"Throughput        : {report['throughput_rps']} req/s ({report['data_received_mb']} MB)")
    print(f"Status Codes      : {report['status_codes']}")
    print(f"Errors            : {report['errors']} (fail rate: {report['failure_rate_pct']}%)")
    if report["aborted_reason"]:
        print(f"STOPPED EARLY     : {report['aborted_reason']}")
    print(f"Top Paths         : {report['top_paths']}")
    print("-" * 58)
    print(
        f"Latency (ms)      : min={lat['min']} | avg={lat['avg']} | "
        f"p50={lat['p50']} | p95={lat['p95']} | p99={lat['p99']} | max={lat['max']}"
    )
    print("=" * 58)

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"Saved JSON report to: {args.json_out}")

    if args.lm_analyze:
        print("\n[LM Studio] Analyzing results...")
        hub.publish("phase", {"msg": "[LM Studio] Analyzing results..."})
        analysis = await lm_analyze(args.lm_url, report)
        print("-" * 58)
        print(analysis)
        print("=" * 58)
        hub.publish("analysis", {"text": analysis})

    hub.publish("finished", {"reason": stats.aborted_reason or "completed"})
    if args.gui:
        print("\n[GUI] Dashboard stays open. Press Enter in this terminal to exit.")
        try:
            input()
        except EOFError:
            pass


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Shadow Virtual Users Load Tester")
    p.add_argument("--url", default="https://rvstechsolution.com", help="Target base URL")
    p.add_argument("-u", "--users", type=int, default=10, help="Virtual users")
    p.add_argument("-l", "--loops", type=int, default=3, help="Steps per user")
    p.add_argument("--ramp-up", type=float, default=5.0, help="Ramp-up seconds")
    p.add_argument("--think-min", type=float, default=1.0, help="Min think time (s)")
    p.add_argument("--think-max", type=float, default=3.0, help="Max think time (s)")
    p.add_argument("--timeout", type=float, default=15.0, help="Per-request timeout (s)")
    p.add_argument("--max-error-rate", type=float, default=0.4, help="Auto-stop fail rate (0.4 = 40%%)")
    p.add_argument("--min-samples", type=int, default=10, help="Min requests before circuit breaker")
    p.add_argument("--json-out", default="", help="Optional JSON output path")
    p.add_argument("--lm-url", default="http://127.0.0.1:1235/v1", help="LM Studio API URL")
    p.add_argument("--lm-analyze", action="store_true", help="Analyze report with LM Studio")
    p.add_argument("--gui", action="store_true", help="Open browser dashboard")
    p.add_argument("--gui-port", type=int, default=8765, help="Dashboard port (default 8765)")
    p.add_argument("--gui-no-open", action="store_true", help="Start dashboard but do not auto-open browser")
    return p.parse_args()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main(parse_args()))
    except KeyboardInterrupt:
        print("\nStopped by user.")