import argparse
import json
import os
import queue
import subprocess
import sys
import threading
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional

BASE_DIR = Path(__file__).resolve().parent
REPORT_DIR = BASE_DIR / "k6_reports"
DEFAULT_LM_URLS = ["http://127.0.0.1:1235/v1", "http://127.0.0.1:1234/v1"]


def detect_lm_studio(preferred_url: str = DEFAULT_LM_URLS[0]) -> tuple[Optional[str], Optional[str]]:
    urls = [preferred_url] + [u for u in DEFAULT_LM_URLS if u != preferred_url]
    for url in urls:
        try:
            with urllib.request.urlopen(f"{url.rstrip('/')}/models", timeout=3) as r:
                models = json.loads(r.read().decode("utf-8")).get("data", [])
                if models:
                    return url.rstrip("/"), models[0]["id"]
        except Exception:
            continue
    return None, None


def ai_parse_command(user_prompt: str, lm_url: str = DEFAULT_LM_URLS[0]) -> dict:
    """Use LM Studio to translate a natural-language test request into structured parameters."""
    resolved_url, model_id = detect_lm_studio(lm_url)
    if not resolved_url:
        return {"error": "LM Studio is not running on ports 1235/1234 or has no model loaded."}

    system_msg = (
        "You are a load-testing configuration assistant for authorized sandbox environments. "
        "Convert the user's request into a single JSON object with these keys:\n"
        '  "engine": "k6" | "max" | "shadow"\n'
        '  "url": string (target URL, default "http://127.0.0.1:8000")\n'
        '  "vus": integer (1 to 500, default 10)\n'
        '  "duration": string (e.g. "30s", "1m", default "30s")\n'
        '  "mode": "crawl" | "single" (default "crawl")\n'
        '  "path": string (default "/")\n'
        '  "no_ai": boolean (default false)\n'
        "Return ONLY valid JSON, no markdown fences or extra text."
    )
    payload = {
        "model": model_id,
        "messages": [
            {"role": "system", "content": system_msg},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.1,
        "max_tokens": 250,
    }
    try:
        req = urllib.request.Request(
            f"{resolved_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=45) as resp:
            raw = json.loads(resp.read().decode("utf-8"))["choices"][0]["message"]["content"].strip()
            if raw.startswith("```"):
                raw = raw.strip("`").lstrip("json").strip()
            return json.loads(raw)
    except Exception as exc:
        return {"error": f"AI parse failed: {type(exc).__name__}: {exc}"}


def build_command(cfg: dict) -> list[str]:
    engine = cfg.get("engine", "k6")
    url = cfg.get("url", "http://127.0.0.1:8000")
    vus = int(cfg.get("vus", 10))
    duration = str(cfg.get("duration", "30s"))
    mode = cfg.get("mode", "crawl")
    path = cfg.get("path", "/")
    no_ai = bool(cfg.get("no_ai", False))

    if engine == "k6":
        cmd = [
            sys.executable,
            str(BASE_DIR / "run_with_ai.py"),
            "--url", url,
            "--vus", str(vus),
            "--duration", duration,
            "--mode", mode,
            "--path", path,
        ]
        if no_ai:
            cmd.append("--no-ai")
        return cmd

    if engine == "max":
        # Convert duration like "30s" -> requests estimate or pass concurrency
        total_reqs = max(vus * 20, 100)
        cmd = [
            sys.executable,
            str(BASE_DIR / "max_load_test.py"),
            "--url", url,
            "--concurrency", str(vus),
            "--requests", str(total_reqs),
        ]
        if not no_ai:
            cmd.append("--ai")
        return cmd

    if engine == "shadow":
        cmd = [
            sys.executable,
            str(BASE_DIR / "shadow_users.py"),
            "--url", url,
            "--users", str(vus),
            "--loops", "5",
            "--no-gui",
        ]
        if not no_ai:
            cmd.append("--ai")
        return cmd

    if engine in ("attack", "hack", "thread", "login", "ramp", "ratelimit"):
        cmd = [
            sys.executable,
            str(BASE_DIR / "attack_suite.py"),
            "--scenario", engine,
            "--url", url,
            "--concurrency", str(vus),
            "--duration", duration,
            "--path", path,
        ]
        if engine == "login":
            cmd += ["--login-path", path if path != "/" else "/login"]
        if engine == "ramp":
            # VUs field becomes the ramp ceiling; step to it in ~10 stages
            cmd += ["--ramp-max", str(vus), "--ramp-step", str(max(1, vus // 10))]
        if engine == "ratelimit":
            # VUs field becomes the expected request limit; send ~1.5x to prove throttling
            cmd += ["--expected-limit", str(vus), "--send-count", str(max(20, int(vus * 1.5)))]
        if not no_ai:
            cmd.append("--ai")
        return cmd

    raise ValueError(f"Unknown engine: {engine}")


class TestRunner:
    """Manages a single background test process and broadcasts logs via SSE."""

    def __init__(self):
        self._lock = threading.Lock()
        self._proc: Optional[subprocess.Popen] = None
        self._subscribers: list[queue.Queue] = []

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=500)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def publish(self, event: str, data: dict) -> None:
        msg = f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
        with self._lock:
            dead = []
            for q in self._subscribers:
                try:
                    q.put_nowait(msg)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._subscribers.remove(q)

    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    def start(self, cfg: dict) -> tuple[bool, str]:
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                return False, "A test is already running."
            cmd = build_command(cfg)
            self._proc = subprocess.Popen(
                cmd,
                cwd=str(BASE_DIR),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
            )

        self.publish("status", {"running": True, "cmd": " ".join(cmd)})
        threading.Thread(target=self._stream_output, args=(self._proc,), daemon=True).start()
        return True, "Started"

    def stop(self) -> bool:
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                self._proc.terminate()
                self.publish("log", {"line": "[SYSTEM] Test stopped by user."})
                return True
            return False

    def _stream_output(self, proc: subprocess.Popen) -> None:
        if proc.stdout:
            for line in proc.stdout:
                self.publish("log", {"line": line.rstrip("\r\n")})
        code = proc.wait()
        self.publish("status", {"running": False, "exit_code": code})


RUNNER = TestRunner()

GUI_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>AI Load & Stress Test Control Center</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--line:#30363d;--txt:#e6edf3;--dim:#8b949e;--acc:#58a6ff;--ok:#3fb950;--bad:#f85149}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.5 "Segoe UI",system-ui,sans-serif;padding:20px;max-width:1100px;margin-inline:auto}
h1{font-size:20px;margin:0 0 4px}
.sub{color:var(--dim);font-size:12px;margin-bottom:16px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:14px}
@media(max-width:760px){.grid{grid-template-columns:1fr}}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:14px}
.card h2{font-size:13px;text-transform:uppercase;letter-spacing:.8px;color:var(--dim);margin:0 0 10px}
label{display:block;font-size:12px;color:var(--dim);margin:8px 0 3px}
input,select,textarea{width:100%;background:#010409;color:var(--txt);border:1px solid var(--line);border-radius:6px;padding:8px;font:inherit}
textarea{resize:vertical;min-height:66px}
.row{display:flex;gap:10px;align-items:center;margin-top:10px;flex-wrap:wrap}
button{background:var(--acc);color:#0d1117;border:0;border-radius:6px;padding:8px 16px;font-weight:600;cursor:pointer}
button:hover{filter:brightness(1.1)}
button.stop{background:var(--bad);color:#fff}
button.sec{background:#21262d;color:var(--txt);border:1px solid var(--line)}
button:disabled{opacity:.5;cursor:default}
.log{background:#010409;border:1px solid var(--line);border-radius:8px;height:320px;overflow-y:auto;padding:10px;font:12px/1.55 Consolas,monospace;white-space:pre-wrap;word-break:break-word}
.badge{display:inline-block;padding:2px 8px;border-radius:10px;font-size:11px;font-weight:600;margin-left:8px}
.badge.idle{background:#30363d;color:var(--dim)}.badge.run{background:#1f6feb33;color:var(--acc)}
</style></head><body>
<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px">
  <div>
    <h1><span data-i18n="title">AI Load &amp; Stress Test Control Center</span> <span id="badge" class="badge idle" data-i18n="idle">IDLE</span></h1>
    <div class="sub" data-i18n="subtitle">Authorized Sandbox Testing &bull; Engines: k6, max, shadow, attack, hack, thread, login &bull; AI: LM Studio</div>
  </div>
  <div>
    <button class="sec" id="langBtn" onclick="toggleLang()">ខ្មែរ / EN</button>
  </div>
</div>

<div class="grid">
  <div class="card">
    <h2 data-i18n="ai_cmd_title">AI Command (Natural Language)</h2>
    <textarea id="aiPrompt" placeholder="e.g. Test http://127.0.0.1:8000 with 25 VUs for 30s using k6"></textarea>
    <div class="row">
      <button class="sec" onclick="askAI()" data-i18n="ask_ai_btn">Ask AI to Configure</button>
      <span id="aiStatus" style="font-size:12px;color:var(--dim)"></span>
    </div>
  </div>

  <div class="card">
    <h2 data-i18n="config_title">Test Configuration</h2>
    <div class="row" style="margin-top:0">
      <div style="flex:1"><label data-i18n="engine_lbl">Engine</label>
        <select id="engine"><option value="k6">k6 (k6_pro.js)</option><option value="max">Asyncio Max (max_load_test.py)</option><option value="shadow">Shadow Users (shadow_users.py)</option><optgroup label="Attack Suite (attack_suite.py)"><option value="attack">Attack — Spike/Burst Stress</option><option value="hack">Hack — Resilience / Fuzz</option><option value="thread">Thread — ThreadPool Load</option><option value="login">Login — Auth Endpoint Load</option><option value="ramp">Ramp — Capacity / Find Breaking Point</option><option value="ratelimit">Rate Limit — Verify DDoS Defense (429)</option></optgroup></select>
      </div>
      <div style="flex:1"><label data-i18n="mode_lbl">Mode</label>
        <select id="mode"><option value="crawl">crawl</option><option value="single">single</option></select>
      </div>
    </div>
    <label data-i18n="url_lbl">Target URL (Sandbox / Authorized)</label>
    <input id="url" value="http://127.0.0.1:8000">
    <div class="row" style="margin-top:4px">
      <div style="flex:1"><label data-i18n="vus_lbl">VUs / Concurrency</label><input id="vus" type="number" value="10" min="1" max="500"></div>
      <div style="flex:1"><label data-i18n="dur_lbl">Duration (k6)</label><input id="duration" value="30s"></div>
      <div style="flex:1"><label data-i18n="path_lbl">Path</label><input id="path" value="/"></div>
    </div>
    <div class="row">
      <label style="display:flex;align-items:center;gap:6px;margin:0"><input id="noAi" type="checkbox" style="width:auto"> <span data-i18n="no_ai_lbl">Skip AI Analysis</span></label>
    </div>
    <div class="row">
      <button id="startBtn" onclick="startTest()" data-i18n="start_btn">&#9654; Start Test</button>
      <button id="stopBtn" class="stop" onclick="stopTest()" disabled data-i18n="stop_btn">&#9632; Stop</button>
    </div>
  </div>
</div>

<div class="card">
  <h2 data-i18n="log_title">Live Terminal Output</h2>
  <div class="log" id="log"></div>
</div>

<script>
const I18N = {
  en: {
    title: 'AI Load & Stress Test Control Center',
    subtitle: 'Authorized Sandbox Testing • Engines: k6, max, shadow, attack, hack, thread, login • AI: LM Studio',
    idle: 'IDLE',
    running: 'RUNNING',
    ai_cmd_title: 'AI Command (Natural Language)',
    ai_ph: 'e.g. Test http://127.0.0.1:8000 with 25 VUs for 30s using k6',
    ask_ai_btn: 'Ask AI to Configure',
    config_title: 'Test Configuration',
    engine_lbl: 'Engine',
    mode_lbl: 'Mode',
    url_lbl: 'Target URL (Sandbox / Authorized)',
    vus_lbl: 'VUs / Concurrency',
    dur_lbl: 'Duration (k6)',
    path_lbl: 'Path',
    no_ai_lbl: 'Skip AI Analysis',
    start_btn: '▶ Start Test',
    stop_btn: '■ Stop',
    log_title: 'Live Terminal Output',
    thinking: 'Thinking...',
    configured: 'Configured by AI!'
  },
  km: {
    title: 'មជ្ឈមណ្ឌលគ្រប់គ្រង Load & Stress Test ដោយ AI',
    subtitle: 'ការធ្វើតេស្តក្នុង Sandbox • ម៉ាស៊ីន: k6, max, shadow, attack, hack, thread, login • AI: LM Studio',
    idle: 'រង់ចាំ',
    running: 'កំពុងដំណើរការ',
    ai_cmd_title: 'បញ្ជា AI (ភាសាធម្មតា)',
    ai_ph: 'ឧ. តេស្ត http://127.0.0.1:8000 ជាមួយ 25 VUs រយៈពេល 30s ដោយប្រើ k6',
    ask_ai_btn: 'ឱ្យ AI រៀបចំការកំណត់',
    config_title: 'ការកំណត់ការធ្វើតេស្ត',
    engine_lbl: 'ម៉ាស៊ីន (Engine)',
    mode_lbl: 'ទម្រង់ (Mode)',
    url_lbl: 'URL គោលដៅ (Sandbox / មានសិទ្ធិ)',
    vus_lbl: 'ចំនួន VUs / Concurrency',
    dur_lbl: 'រយៈពេល (k6)',
    path_lbl: 'ផ្លូវ (Path)',
    no_ai_lbl: 'រំលងការវិភាគដោយ AI',
    start_btn: '▶ ចាប់ផ្តើមតេស្ត',
    stop_btn: '■ បញ្ឈប់',
    log_title: 'លទ្ធផល Terminal ផ្ទាល់',
    thinking: 'កំពុងគិត...',
    configured: 'AI បានរៀបចំរួចរាល់!'
  }
};
let curLang = localStorage.getItem('lang') || 'en';
function applyLang(){
  const t = I18N[curLang] || I18N.en;
  document.querySelectorAll('[data-i18n]').forEach(el => {
    const k = el.getAttribute('data-i18n');
    if(t[k]) el.textContent = t[k];
  });
  document.getElementById('aiPrompt').placeholder = t.ai_ph;
  const b = document.getElementById('badge');
  b.textContent = b.classList.contains('run') ? t.running : t.idle;
}
function toggleLang(){
  curLang = curLang === 'en' ? 'km' : 'en';
  localStorage.setItem('lang', curLang);
  applyLang();
}
applyLang();

const logEl = document.getElementById('log');
function addLog(t){
  const d = document.createElement('div');
  d.textContent = t;
  logEl.appendChild(d);
  while(logEl.children.length > 500) logEl.removeChild(logEl.firstChild);
  logEl.scrollTop = logEl.scrollHeight;
}
function setRunning(r){
  document.getElementById('startBtn').disabled = r;
  document.getElementById('stopBtn').disabled = !r;
  const b = document.getElementById('badge');
  b.textContent = r ? 'RUNNING' : 'IDLE';
  b.className = 'badge ' + (r ? 'run' : 'idle');
}
async function askAI(){
  const prompt = document.getElementById('aiPrompt').value.trim();
  if(!prompt) return;
  document.getElementById('aiStatus').textContent = 'Thinking...';
  const res = await fetch('/api/ai-parse', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({prompt})});
  const data = await res.json();
  if(data.error){ document.getElementById('aiStatus').textContent = data.error; return; }
  if(data.engine) document.getElementById('engine').value = data.engine;
  if(data.url) document.getElementById('url').value = data.url;
  if(data.vus) document.getElementById('vus').value = data.vus;
  if(data.duration) document.getElementById('duration').value = data.duration;
  if(data.mode) document.getElementById('mode').value = data.mode;
  if(data.path) document.getElementById('path').value = data.path;
  document.getElementById('noAi').checked = !!data.no_ai;
  document.getElementById('aiStatus').textContent = 'Configured by AI!';
}
async function startTest(){
  logEl.innerHTML = '';
  const body = {
    engine: document.getElementById('engine').value,
    url: document.getElementById('url').value.trim(),
    vus: parseInt(document.getElementById('vus').value || '10', 10),
    duration: document.getElementById('duration').value.trim(),
    mode: document.getElementById('mode').value,
    path: document.getElementById('path').value.trim(),
    no_ai: document.getElementById('noAi').checked
  };
  const res = await fetch('/api/start', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
  const data = await res.json();
  if(!data.ok) addLog('[ERROR] ' + data.message);
}
async function stopTest(){ await fetch('/api/stop', {method:'POST'}); }

const es = new EventSource('/events');
es.addEventListener('log', e => addLog(JSON.parse(e.data).line));
es.addEventListener('status', e => {
  const s = JSON.parse(e.data);
  setRunning(!!s.running);
  if(s.cmd) addLog('[CMD] ' + s.cmd);
  if(s.exit_code !== undefined) addLog('[EXIT] Code ' + s.exit_code);
});
</script></body></html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, code: int, data: dict):
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            body = GUI_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = RUNNER.subscribe()
            try:
                while True:
                    try:
                        msg = q.get(timeout=15)
                        self.wfile.write(msg.encode("utf-8"))
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except Exception:
                pass
            finally:
                RUNNER.unsubscribe(q)
            return

        self.send_error(404)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send_json(400, {"error": "Invalid JSON"})
            return

        if self.path == "/api/ai-parse":
            self._send_json(200, ai_parse_command(data.get("prompt", "")))
            return

        if self.path == "/api/start":
            ok, msg = RUNNER.start(data)
            self._send_json(200 if ok else 409, {"ok": ok, "message": msg})
            return

        if self.path == "/api/stop":
            stopped = RUNNER.stop()
            self._send_json(200, {"ok": stopped})
            return

        self.send_error(404)


def run_gui(port: int):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    url = f"http://127.0.0.1:{port}"
    print(f"GUI Control Center running at {url}")
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down GUI...")
        RUNNER.stop()
        server.shutdown()


def main():
    p = argparse.ArgumentParser(description="Unified AI Load & Stress Test Tool (CLI + GUI)")
    p.add_argument("--gui", action="store_true", help="Launch the Web GUI Control Center")
    p.add_argument("--port", type=int, default=8080, help="Port for Web GUI (default: 8080)")
    p.add_argument("--ai-prompt", default="", help="Natural language instruction for AI to configure & run")
    p.add_argument("--engine", choices=["k6", "max", "shadow", "attack", "hack", "thread", "login", "ramp", "ratelimit"], default="k6", help="Load test engine")
    p.add_argument("--url", default="http://127.0.0.1:8000", help="Target sandbox URL")
    p.add_argument("--vus", type=int, default=10, help="Virtual users / concurrency")
    p.add_argument("--duration", default="30s", help="Test duration (k6)")
    p.add_argument("--mode", choices=["crawl", "single"], default="crawl")
    p.add_argument("--path", default="/")
    p.add_argument("--no-ai", action="store_true", help="Disable LM Studio post-test analysis")
    args = p.parse_args()

    if args.gui:
        run_gui(args.port)
        return

    cfg = {
        "engine": args.engine,
        "url": args.url,
        "vus": args.vus,
        "duration": args.duration,
        "mode": args.mode,
        "path": args.path,
        "no_ai": args.no_ai,
    }

    if args.ai_prompt:
        print(f"[AI] Parsing instruction: {args.ai_prompt}")
        parsed = ai_parse_command(args.ai_prompt)
        if "error" in parsed:
            print(f"[AI Error] {parsed['error']}")
            sys.exit(1)
        cfg.update(parsed)
        print(f"[AI] Configured: {json.dumps(cfg)}")

    cmd = build_command(cfg)
    print(f"[Run] {' '.join(cmd)}")
    sys.exit(subprocess.call(cmd, cwd=str(BASE_DIR)))


if __name__ == "__main__":
    main()
