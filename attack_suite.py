"""
attack_suite.py — extra load & resilience test engines ("skills") for the
AI Load & Stress Test Control Center.

FOR AUTHORIZED SANDBOX / OWN-INFRASTRUCTURE TESTING ONLY.
These scenarios generate traffic against a target you are allowed to test
(by default http://127.0.0.1:8000). They measure how a service behaves under
load / malformed input — they are NOT tools for gaining unauthorized access.

Scenarios (--scenario):
  attack  Spike/burst stress — alternating high-concurrency bursts and rests.
  hack    Resilience/fuzz — sends malformed & edge-case requests, checks the
          server degrades gracefully (no 5xx storm / crash).
  thread  Thread-pool synchronous load generator (contrast to the asyncio engines).
  login   Auth-endpoint load test — fetches a CSRF token then POSTs FIXED test
          credentials concurrently to measure login throughput/latency.
"""

import argparse
import asyncio
import json
import math
import random
import re
import sys
import time
import urllib.request
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Optional

import aiohttp

DEFAULT_LM_URLS = ["http://127.0.0.1:1235/v1", "http://127.0.0.1:1234/v1"]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.0 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
]

CSRF_META_RE = re.compile(
    r'<meta[^>]+name=["\']csrf-token["\'][^>]+content=["\']([^"\']+)["\']', re.IGNORECASE
)
CSRF_INPUT_RE = re.compile(
    r'<input[^>]+name=["\'](?:csrf_token|_csrf|csrfmiddlewaretoken|authenticity_token)["\']'
    r'[^>]+value=["\']([^"\']+)["\']',
    re.IGNORECASE,
)


# --------------------------------------------------------------------------- #
# Shared stats
# --------------------------------------------------------------------------- #
@dataclass
class Stats:
    total_target: int
    completed: int = 0
    bytes_received: int = 0
    status_codes: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)
    latencies_ms: list = field(default_factory=list)
    start_time: float = field(default_factory=time.perf_counter)
    max_samples: int = 50000

    @property
    def error_count(self) -> int:
        return sum(self.errors.values())

    @property
    def elapsed(self) -> float:
        return max(time.perf_counter() - self.start_time, 1e-6)

    def record_latency(self, ms: float) -> None:
        if len(self.latencies_ms) < self.max_samples:
            self.latencies_ms.append(ms)
        else:
            idx = random.randint(0, self.completed)
            if idx < self.max_samples:
                self.latencies_ms[idx] = ms

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        s = sorted(self.latencies_ms)
        k = (len(s) - 1) * (p / 100.0)
        f, c = math.floor(k), math.ceil(k)
        if f == c:
            return s[int(k)]
        return s[f] * (c - k) + s[c] * (k - f)

    def summary(self, scenario: str, url: str) -> dict:
        ok = sum(v for code, v in self.status_codes.items() if 200 <= code < 400)
        return {
            "scenario": scenario,
            "target": url,
            "requests": self.completed,
            "duration_s": round(self.elapsed, 2),
            "rps": round(self.completed / self.elapsed, 1),
            "ok": ok,
            "errors": self.error_count,
            "error_rate_pct": round(self.error_count / self.completed * 100, 2) if self.completed else 0.0,
            "status_codes": dict(sorted(self.status_codes.items())),
            "error_types": dict(self.errors),
            "latency_ms": {
                "avg": round(sum(self.latencies_ms) / len(self.latencies_ms), 1) if self.latencies_ms else 0.0,
                "p50": round(self.percentile(50), 1),
                "p95": round(self.percentile(95), 1),
                "p99": round(self.percentile(99), 1),
                "max": round(max(self.latencies_ms), 1) if self.latencies_ms else 0.0,
            },
        }


def parse_duration(text: str) -> float:
    """Convert '30s' / '1m' / '90' -> seconds (float)."""
    text = str(text).strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(ms|s|m|h)?", text)
    if not m:
        return 30.0
    val = float(m.group(1))
    unit = m.group(2) or "s"
    return val * {"ms": 0.001, "s": 1, "m": 60, "h": 3600}[unit]


def banner(scenario: str, url: str, concurrency: int, duration: float) -> None:
    print("=" * 62)
    print(f"  ATTACK SUITE  |  scenario = {scenario.upper()}")
    print("  Authorized sandbox / own-infrastructure testing only")
    print("-" * 62)
    print(f"  Target      : {url}")
    print(f"  Concurrency : {concurrency}")
    print(f"  Duration    : {duration:.0f}s")
    print("=" * 62)


# --------------------------------------------------------------------------- #
# aiohttp helper
# --------------------------------------------------------------------------- #
async def do_request(session, method, url, stats, **kwargs):
    t0 = time.perf_counter()
    try:
        async with session.request(method, url, **kwargs) as resp:
            body = await resp.read()
            stats.bytes_received += len(body)
            stats.status_codes[resp.status] += 1
            if resp.status >= 500:
                stats.errors[f"http_{resp.status}"] += 1
            stats.record_latency((time.perf_counter() - t0) * 1000)
            stats.completed += 1
            return resp.status, body
    except asyncio.TimeoutError:
        stats.errors["timeout"] += 1
        stats.completed += 1
    except Exception as exc:
        stats.errors[type(exc).__name__] += 1
        stats.completed += 1
    return None, b""


async def live_progress(stats: Stats, stop: asyncio.Event, label: str = "") -> None:
    while not stop.is_set():
        await asyncio.sleep(1.0)
        rps = stats.completed / stats.elapsed
        sys.stdout.write(
            f"\r[{label}] reqs: {stats.completed:>7} | RPS: {rps:7.1f} | "
            f"errors: {stats.error_count:>5} | elapsed: {stats.elapsed:5.1f}s   "
        )
        sys.stdout.flush()


# --------------------------------------------------------------------------- #
# Scenario: attack (spike / burst stress)
# --------------------------------------------------------------------------- #
async def run_attack(url, concurrency, duration, path):
    target = urllib.parse.urljoin(url, path)
    stats = Stats(total_target=0)
    deadline = time.perf_counter() + duration
    stop = asyncio.Event()
    connector = aiohttp.TCPConnector(limit=0, ssl=False)
    timeout = aiohttp.ClientTimeout(total=20)

    print(f"[attack] Spike pattern: burst of {concurrency} -> short rest, repeating.\n")
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        prog = asyncio.create_task(live_progress(stats, stop, "attack"))
        wave = 0
        while time.perf_counter() < deadline:
            wave += 1
            headers = {"User-Agent": random.choice(USER_AGENTS)}
            burst = [do_request(session, "GET", target, stats, headers=headers)
                     for _ in range(concurrency)]
            await asyncio.gather(*burst)
            # brief rest between spikes = the characteristic "attack" sawtooth
            await asyncio.sleep(0.2 if wave % 3 else 0.0)
        stop.set()
        await prog
    return stats.summary("attack", target)


# --------------------------------------------------------------------------- #
# Scenario: ramp (capacity / ramp-to-failure)
# --------------------------------------------------------------------------- #
async def run_ramp(url, start_c, max_c, step, step_seconds, path, fail_err_pct, fail_p95_ms):
    """Step concurrency up stage by stage until the endpoint degrades.

    Reports the capacity ceiling: the last stage that stayed within the
    error-rate and p95-latency thresholds. For your OWN service only.
    """
    target = urllib.parse.urljoin(url, path)
    connector = aiohttp.TCPConnector(limit=0, ssl=False)
    timeout = aiohttp.ClientTimeout(total=20)

    print(f"[ramp] Ramp-to-failure: {start_c} -> {max_c} concurrency, "
          f"+{step} every {step_seconds:.0f}s.")
    print(f"       Degrade thresholds: error_rate > {fail_err_pct}%  OR  p95 > {fail_p95_ms}ms\n")

    stages = []
    last_healthy = None
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        c = start_c
        while c <= max_c:
            stage = Stats(total_target=0)
            stop = asyncio.Event()
            deadline = time.perf_counter() + step_seconds

            async def worker():
                while time.perf_counter() < deadline:
                    await do_request(session, "GET", target, stage,
                                     headers={"User-Agent": random.choice(USER_AGENTS)})

            await asyncio.gather(*[worker() for _ in range(c)])
            stop.set()

            s = stage.summary("ramp", target)
            s["concurrency"] = c
            p95 = s["latency_ms"]["p95"]
            err = s["error_rate_pct"]
            degraded = err > fail_err_pct or p95 > fail_p95_ms
            status = "DEGRADED" if degraded else "ok"
            print(f"  concurrency={c:<5} RPS={s['rps']:>8.1f}  "
                  f"err={err:>5.1f}%  p95={p95:>7.1f}ms  -> {status}")
            stages.append(s)
            if degraded:
                break
            last_healthy = s
            c += step

    ceiling = last_healthy or (stages[0] if stages else {})
    print("\n" + "-" * 62)
    if last_healthy:
        print(f"  CAPACITY CEILING: ~{ceiling['concurrency']} concurrent users "
              f"(~{ceiling['rps']:.0f} RPS) before degrading.")
    else:
        print("  Endpoint degraded at the very first stage — lower --ramp-start "
              "or investigate the service.")
    print("-" * 62)

    return {
        "scenario": "ramp",
        "target": target,
        "capacity_ceiling_concurrency": ceiling.get("concurrency"),
        "capacity_ceiling_rps": ceiling.get("rps"),
        "thresholds": {"max_error_rate_pct": fail_err_pct, "max_p95_ms": fail_p95_ms},
        "stages": stages,
    }


# --------------------------------------------------------------------------- #
# Scenario: ratelimit (DDoS-defense verification)
# --------------------------------------------------------------------------- #
async def run_ratelimit(url, path, expected_limit, window_seconds, send_count):
    """Verify the endpoint enforces rate limiting (returns 429 past the limit).

    This is a DEFENSE correctness check, not a flood: it sends a bounded number
    of sequential requests from one client and reports whether — and at which
    request — the server begins throttling. Use on your OWN service.
    """
    target = urllib.parse.urljoin(url, path)
    connector = aiohttp.TCPConnector(limit=1, ssl=False)
    timeout = aiohttp.ClientTimeout(total=15)

    print(f"[ratelimit] Verifying rate limiting on {target}")
    print(f"            Expected limit: {expected_limit} requests / {window_seconds:.0f}s")
    print(f"            Sending {send_count} sequential requests from one client.\n")

    codes = Counter()
    first_429_at = None
    throttle_statuses = {429, 503}
    first_block_at = None

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        t0 = time.perf_counter()
        for i in range(1, send_count + 1):
            try:
                async with session.get(
                    target, headers={"User-Agent": random.choice(USER_AGENTS)},
                    allow_redirects=False,
                ) as resp:
                    await resp.read()
                    codes[resp.status] += 1
                    if resp.status == 429 and first_429_at is None:
                        first_429_at = i
                    if resp.status in throttle_statuses and first_block_at is None:
                        first_block_at = i
            except Exception as exc:
                codes[f"err:{type(exc).__name__}"] += 1
            if i % 25 == 0 or i == send_count:
                sys.stdout.write(f"\r  sent {i}/{send_count}  "
                                 f"(2xx={sum(v for c,v in codes.items() if isinstance(c,int) and 200<=c<300)}, "
                                 f"429={codes.get(429,0)})   ")
                sys.stdout.flush()
        elapsed = time.perf_counter() - t0

    print("\n\n" + "-" * 62)
    got_429 = codes.get(429, 0)
    # Verdict logic
    if got_429 > 0:
        verdict = "PASS"
        detail = (f"Rate limiting ACTIVE — first 429 at request #{first_429_at}, "
                  f"{got_429} throttled total.")
        if first_429_at and first_429_at <= expected_limit + 1:
            detail += " Triggered at/under the expected limit. ✅"
        else:
            detail += (f" NOTE: first 429 came at #{first_429_at}, later than the "
                       f"expected limit of {expected_limit} — limit may be looser than configured.")
    elif first_block_at:
        verdict = "PARTIAL"
        detail = (f"No 429, but saw throttle-like status at #{first_block_at}. "
                  "Check whether your limiter uses 503 instead of 429.")
    else:
        verdict = "FAIL"
        detail = (f"NO throttling after {send_count} requests in {elapsed:.1f}s. "
                  "The endpoint appears to have NO rate limit — a real DDoS risk. "
                  "Add rate limiting (nginx limit_req, app token-bucket, or CDN/WAF).")

    print(f"  VERDICT: {verdict}")
    print(f"  {detail}")
    print("-" * 62)

    return {
        "scenario": "ratelimit",
        "target": target,
        "expected_limit": expected_limit,
        "window_seconds": window_seconds,
        "requests_sent": send_count,
        "elapsed_s": round(elapsed, 2),
        "status_codes": {str(k): v for k, v in sorted(codes.items(), key=lambda x: str(x[0]))},
        "first_429_at": first_429_at,
        "throttled_429": got_429,
        "verdict": verdict,
        "detail": detail,
    }


# --------------------------------------------------------------------------- #
# Scenario: hack (resilience / fuzz)
# --------------------------------------------------------------------------- #
FUZZ_PATHS = [
    "/", "/../../../../etc/passwd", "/%2e%2e/%2e%2e/", "/?q=" + "A" * 2048,
    "/null%00byte", "/<script>alert(1)</script>", "/' OR '1'='1",
    "/.git/config", "/?" + "&".join(f"p{i}=1" for i in range(50)),
]
FUZZ_METHODS = ["GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE"]
FUZZ_BODIES = [b"", b"{", b"{\"a\":" + b"9" * 500 + b"}", b"A" * 4096, b"%00%00%00"]


async def run_hack(url, concurrency, duration, path):
    stats = Stats(total_target=0)
    deadline = time.perf_counter() + duration
    stop = asyncio.Event()
    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)
    timeout = aiohttp.ClientTimeout(total=15)

    print("[hack] Resilience/fuzz: malformed methods, paths, headers & bodies.")
    print("       Goal = server should reject cleanly (4xx), not 5xx/crash.\n")

    async def worker(session):
        while time.perf_counter() < deadline:
            method = random.choice(FUZZ_METHODS)
            fuzz_path = random.choice(FUZZ_PATHS)
            target = urllib.parse.urljoin(url, path.rstrip("/") + fuzz_path) \
                if path != "/" else urllib.parse.urljoin(url, fuzz_path)
            headers = {
                "User-Agent": random.choice(USER_AGENTS) if random.random() > 0.3 else "x" * 300,
                "Content-Type": random.choice(["application/json", "text/plain", "???/???"]),
                "X-Fuzz": "".join(random.choice("ABCD{}%<>") for _ in range(20)),
            }
            kwargs = {"headers": headers, "allow_redirects": False}
            if method in ("POST", "PUT", "PATCH"):
                kwargs["data"] = random.choice(FUZZ_BODIES)
            await do_request(session, method, target, stats, **kwargs)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        prog = asyncio.create_task(live_progress(stats, stop, "hack"))
        await asyncio.gather(*[worker(session) for _ in range(concurrency)])
        stop.set()
        await prog

    summary = stats.summary("hack", url)
    server_errors = sum(v for c, v in stats.status_codes.items() if c >= 500)
    summary["server_5xx"] = server_errors
    summary["verdict"] = (
        "GOOD: no 5xx — server rejected malformed input cleanly"
        if server_errors == 0 and "timeout" not in stats.errors
        else "ATTENTION: server threw 5xx / timeouts under malformed input"
    )
    return summary


# --------------------------------------------------------------------------- #
# Scenario: thread (thread-pool synchronous load)
# --------------------------------------------------------------------------- #
def run_thread(url, concurrency, duration, path):
    target = urllib.parse.urljoin(url, path)
    stats = Stats(total_target=0)
    deadline = time.perf_counter() + duration
    print(f"[thread] ThreadPool load: {concurrency} worker threads (urllib).\n")

    def worker() -> None:
        while time.perf_counter() < deadline:
            req = urllib.request.Request(
                target, headers={"User-Agent": random.choice(USER_AGENTS)}
            )
            t0 = time.perf_counter()
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    body = resp.read()
                    stats.bytes_received += len(body)
                    stats.status_codes[resp.status] += 1
                    stats.record_latency((time.perf_counter() - t0) * 1000)
            except urllib.error.HTTPError as e:
                stats.status_codes[e.code] += 1
                if e.code >= 500:
                    stats.errors[f"http_{e.code}"] += 1
                stats.record_latency((time.perf_counter() - t0) * 1000)
            except Exception as exc:
                stats.errors[type(exc).__name__] += 1
            finally:
                stats.completed += 1

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker) for _ in range(concurrency)]
        last = 0.0
        while any(not f.done() for f in futures):
            time.sleep(1.0)
            rps = stats.completed / stats.elapsed
            sys.stdout.write(
                f"\r[thread] reqs: {stats.completed:>7} | RPS: {rps:7.1f} | "
                f"errors: {stats.error_count:>5} | elapsed: {stats.elapsed:5.1f}s   "
            )
            sys.stdout.flush()
        for f in as_completed(futures):
            f.result()
    print()
    return stats.summary("thread", target)


# --------------------------------------------------------------------------- #
# Scenario: login (auth-endpoint load test, fixed test credentials)
# --------------------------------------------------------------------------- #
async def fetch_csrf(session, login_url):
    try:
        async with session.get(login_url) as resp:
            html = await resp.text(errors="replace")
            for rx in (CSRF_META_RE, CSRF_INPUT_RE):
                m = rx.search(html)
                if m:
                    return m.group(1)
    except Exception:
        pass
    return None


async def run_login(url, concurrency, duration, login_path, username, password):
    login_url = urllib.parse.urljoin(url, login_path)
    stats = Stats(total_target=0)
    deadline = time.perf_counter() + duration
    stop = asyncio.Event()
    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)
    timeout = aiohttp.ClientTimeout(total=20)

    print(f"[login] Auth-endpoint load test against {login_url}")
    print(f"        Using FIXED test credentials user='{username}' "
          f"(performance test, not credential guessing).\n")

    async def worker(session):
        while time.perf_counter() < deadline:
            token = await fetch_csrf(session, login_url)
            form = {"username": username, "password": password,
                    "email": username, "user": username, "pass": password}
            if token:
                for k in ("csrf_token", "_csrf", "csrfmiddlewaretoken", "authenticity_token"):
                    form[k] = token
            await do_request(
                session, "POST", login_url, stats,
                data=form,
                headers={"User-Agent": random.choice(USER_AGENTS)},
                allow_redirects=False,
            )

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        prog = asyncio.create_task(live_progress(stats, stop, "login"))
        await asyncio.gather(*[worker(session) for _ in range(concurrency)])
        stop.set()
        await prog

    summary = stats.summary("login", login_url)
    auth_ok = stats.status_codes.get(200, 0) + stats.status_codes.get(302, 0)
    rate_limited = stats.status_codes.get(429, 0)
    summary["login_2xx_3xx"] = auth_ok
    summary["rate_limited_429"] = rate_limited
    return summary


# --------------------------------------------------------------------------- #
# Optional AI analysis via LM Studio
# --------------------------------------------------------------------------- #
def ai_analyze(summary: dict) -> None:
    for base in DEFAULT_LM_URLS:
        try:
            with urllib.request.urlopen(f"{base.rstrip('/')}/models", timeout=4) as r:
                models = json.loads(r.read().decode("utf-8")).get("data", [])
                if not models:
                    continue
                model_id = models[0]["id"]
        except Exception:
            continue
        payload = {
            "model": model_id,
            "messages": [
                {"role": "system", "content": "You are a senior performance/security test engineer. Be concise and technical."},
                {"role": "user", "content":
                    "Analyze this load/resilience test result in 4 bullet points "
                    "(health, latency, bottleneck/risk, next step):\n\n"
                    + json.dumps(summary, indent=2)},
            ],
            "temperature": 0.2,
            "max_tokens": 400,
        }
        try:
            req = urllib.request.Request(
                f"{base.rstrip('/')}/chat/completions",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=90) as resp:
                content = json.loads(resp.read().decode("utf-8"))["choices"][0]["message"]["content"].strip()
                print("\n[AI Analysis] (" + model_id + ")")
                print("-" * 62)
                print(content)
                print("=" * 62)
                return
        except Exception as exc:
            print(f"\n[AI analysis failed: {type(exc).__name__}]")
            return
    print("\n[AI] LM Studio not detected on ports 1235/1234 — skipping analysis.")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def main() -> None:
    p = argparse.ArgumentParser(description="Extra load & resilience test engines (authorized sandbox only)")
    p.add_argument("--scenario", choices=["attack", "hack", "thread", "login", "ramp", "ratelimit"], required=True)
    p.add_argument("--url", default="http://127.0.0.1:8000")
    p.add_argument("--concurrency", type=int, default=10)
    p.add_argument("--duration", default="30s")
    p.add_argument("--path", default="/")
    p.add_argument("--login-path", default="/login")
    p.add_argument("--username", default="testuser")
    p.add_argument("--password", default="Passw0rd!test")
    # ramp (capacity) options
    p.add_argument("--ramp-start", type=int, default=10, help="ramp: starting concurrency")
    p.add_argument("--ramp-max", type=int, default=200, help="ramp: max concurrency")
    p.add_argument("--ramp-step", type=int, default=10, help="ramp: concurrency increment per stage")
    p.add_argument("--ramp-step-seconds", type=float, default=10.0, help="ramp: seconds per stage")
    p.add_argument("--fail-err-pct", type=float, default=5.0, help="ramp: error-rate %% that counts as degraded")
    p.add_argument("--fail-p95-ms", type=float, default=2000.0, help="ramp: p95 latency (ms) that counts as degraded")
    # ratelimit (DDoS-defense verification) options
    p.add_argument("--expected-limit", type=int, default=100, help="ratelimit: requests allowed before throttling")
    p.add_argument("--window-seconds", type=float, default=60.0, help="ratelimit: the limit's time window")
    p.add_argument("--send-count", type=int, default=150, help="ratelimit: how many requests to send (bounded)")
    p.add_argument("--ai", action="store_true", help="Run LM Studio analysis on the result")
    args = p.parse_args()

    concurrency = max(1, min(args.concurrency, 1000))
    duration = parse_duration(args.duration)
    if args.scenario == "ramp":
        print("=" * 62)
        print("  ATTACK SUITE  |  scenario = RAMP (capacity / breaking point)")
        print("  Authorized sandbox / own-infrastructure testing only")
        print("-" * 62)
        print(f"  Target      : {args.url}")
        print(f"  Ramp        : {max(1, args.ramp_start)} -> {max(1, args.ramp_max)} "
              f"(+{max(1, args.ramp_step)} every {args.ramp_step_seconds:.0f}s)")
        print("=" * 62)
    elif args.scenario != "ratelimit":
        banner(args.scenario, args.url, concurrency, duration)

    if args.scenario == "attack":
        summary = asyncio.run(run_attack(args.url, concurrency, duration, args.path))
    elif args.scenario == "hack":
        summary = asyncio.run(run_hack(args.url, concurrency, duration, args.path))
    elif args.scenario == "login":
        summary = asyncio.run(run_login(args.url, concurrency, duration,
                                        args.login_path, args.username, args.password))
    elif args.scenario == "ramp":
        summary = asyncio.run(run_ramp(
            args.url, max(1, args.ramp_start), max(1, args.ramp_max),
            max(1, args.ramp_step), args.ramp_step_seconds, args.path,
            args.fail_err_pct, args.fail_p95_ms))
    elif args.scenario == "ratelimit":
        summary = asyncio.run(run_ratelimit(
            args.url, args.path, max(1, args.expected_limit),
            args.window_seconds, max(1, args.send_count)))
    else:  # thread
        summary = run_thread(args.url, concurrency, duration, args.path)

    print("\n\n--- RESULT ---")
    print(json.dumps(summary, indent=2))

    if args.ai:
        ai_analyze(summary)


if __name__ == "__main__":
    main()
