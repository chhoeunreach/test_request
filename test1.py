import argparse
import asyncio
import json
import math
import random
import socket
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Optional

import aiohttp

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Connection": "keep-alive",
}


@dataclass
class Stats:
    total_target: int
    completed: int = 0
    bytes_received: int = 0
    tokens_generated: int = 0
    status_codes: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)
    latencies_ms: list[float] = field(default_factory=list)
    start_time: float = field(default_factory=time.perf_counter)

    @property
    def error_count(self) -> int:
        return sum(self.errors.values())

    @property
    def elapsed(self) -> float:
        return max(time.perf_counter() - self.start_time, 1e-6)

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        sorted_vals = sorted(self.latencies_ms)
        k = (len(sorted_vals) - 1) * (p / 100.0)
        f = math.floor(k)
        c = math.ceil(k)
        if f == c:
            return sorted_vals[int(k)]
        return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


class RateLimiter:
    def __init__(self, rate_per_sec: float):
        self.interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
        self._lock = asyncio.Lock()
        self._next_time = time.perf_counter()

    async def acquire(self) -> None:
        if self.interval <= 0:
            return
        async with self._lock:
            now = time.perf_counter()
            if self._next_time > now:
                await asyncio.sleep(self._next_time - now)
                now = time.perf_counter()
            self._next_time = now + self.interval


async def lm_get_model(session: aiohttp.ClientSession, lm_url: str) -> Optional[str]:
    """Fetch the currently loaded model ID from LM Studio."""
    models_url = f"{lm_url.rstrip('/')}/models"
    try:
        async with session.get(models_url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status == 200:
                data = await resp.json()
                models = data.get("data", [])
                if models:
                    return models[0].get("id")
    except Exception:
        pass
    return None


async def lm_analyze_report(
    session: aiohttp.ClientSession,
    lm_url: str,
    model: str,
    report: dict,
) -> str:
    """Send the finished load-test JSON report to LM Studio for analysis."""
    chat_url = f"{lm_url.rstrip('/')}/chat/completions"
    prompt = (
        "You are a senior performance engineer. Analyze this HTTP load test report "
        "in concise bullet points:\n"
        "1. Overall health (success rate & error breakdown)\n"
        "2. Latency analysis (p50 vs p95/p99)\n"
        "3. Likely bottleneck (origin CPU, CDN rate limit, network timeout, or client)\n"
        "4. Top 2 actionable next steps.\n\n"
        f"REPORT JSON:\n{json.dumps(report, indent=2)}"
    )
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "Be technical, direct, and concise."},
            {"role": "user", "content": prompt},
        ],
        "temperature": 0.2,
        "max_tokens": 500,
    }
    try:
        async with session.post(
            chat_url,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=90),
        ) as resp:
            if resp.status != 200:
                return f"[LM Studio returned HTTP {resp.status}]"
            data = await resp.json()
            return data["choices"][0]["message"]["content"].strip()
    except Exception as exc:
        return f"[LM Studio analysis failed: {type(exc).__name__}: {exc}]"


async def progress_reporter(stats: Stats, stop_event: asyncio.Event, lm_bench: bool) -> None:
    while not stop_event.is_set():
        await asyncio.sleep(0.5)
        pct = (stats.completed / stats.total_target * 100) if stats.total_target else 0
        rps = stats.completed / stats.elapsed
        extra = ""
        if lm_bench:
            tps = stats.tokens_generated / stats.elapsed
            extra = f" | Tok/s: {tps:5.1f}"
        sys.stdout.write(
            f"\rProgress: {stats.completed}/{stats.total_target} ({pct:5.1f}%) | "
            f"RPS: {rps:6.1f}{extra} | Errors: {stats.error_count} | "
            f"Elapsed: {stats.elapsed:5.1f}s"
        )
        sys.stdout.flush()


async def send_http_request(
    session: aiohttp.ClientSession,
    url: str,
    method: str,
    headers: dict,
    retries: int,
    stats: Stats,
) -> None:
    last_exc: Optional[Exception] = None
    for attempt in range(retries + 1):
        t0 = time.perf_counter()
        try:
            async with session.request(method, url, headers=headers) as resp:
                body = await resp.read()
                latency_ms = (time.perf_counter() - t0) * 1000.0
                stats.latencies_ms.append(latency_ms)
                stats.status_codes[resp.status] += 1
                stats.bytes_received += len(body)
                return
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_exc = exc
            if attempt < retries:
                await asyncio.sleep(0.2 * (2 ** attempt) + random.uniform(0, 0.1))

    if last_exc is not None:
        stats.errors[type(last_exc).__name__] += 1


async def send_lm_bench_request(
    session: aiohttp.ClientSession,
    lm_url: str,
    model: str,
    prompt: str,
    max_tokens: int,
    retries: int,
    stats: Stats,
) -> None:
    chat_url = f"{lm_url.rstrip('/')}/chat/completions"
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0.7,
    }
    last_exc: Optional[Exception] = None
    for attempt in range(retries + 1):
        t0 = time.perf_counter()
        try:
            async with session.post(chat_url, json=payload) as resp:
                raw = await resp.read()
                latency_ms = (time.perf_counter() - t0) * 1000.0
                stats.latencies_ms.append(latency_ms)
                stats.status_codes[resp.status] += 1
                stats.bytes_received += len(raw)
                if resp.status == 200:
                    data = json.loads(raw)
                    usage = data.get("usage", {})
                    stats.tokens_generated += usage.get("completion_tokens", 0)
                return
        except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError) as exc:
            last_exc = exc
            if attempt < retries:
                await asyncio.sleep(0.2 * (2 ** attempt) + random.uniform(0, 0.1))

    if last_exc is not None:
        stats.errors[type(last_exc).__name__] += 1


async def worker(
    start_delay: float,
    queue: asyncio.Queue,
    session: aiohttp.ClientSession,
    limiter: Optional[RateLimiter],
    args: argparse.Namespace,
    lm_model: str,
    stats: Stats,
) -> None:
    if start_delay > 0:
        await asyncio.sleep(start_delay)

    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break

        if limiter:
            await limiter.acquire()

        if args.lm_bench:
            await send_lm_bench_request(
                session=session,
                lm_url=args.lm_url,
                model=lm_model,
                prompt=args.lm_prompt,
                max_tokens=args.lm_max_tokens,
                retries=args.retries,
                stats=stats,
            )
        else:
            await send_http_request(
                session=session,
                url=args.url,
                method=args.method,
                headers=DEFAULT_HEADERS,
                retries=args.retries,
                stats=stats,
            )

        stats.completed += 1
        queue.task_done()


def build_report(args: argparse.Namespace, stats: Stats, lm_model: str) -> dict:
    duration = stats.elapsed
    throughput = stats.completed / duration if duration > 0 else 0.0
    mb_total = stats.bytes_received / (1024 * 1024)
    avg_latency = (
        sum(stats.latencies_ms) / len(stats.latencies_ms) if stats.latencies_ms else 0.0
    )

    report = {
        "mode": "lm_studio_bench" if args.lm_bench else "http_load_test",
        "target_url": f"{args.lm_url.rstrip('/')}/chat/completions" if args.lm_bench else args.url,
        "method": "POST" if args.lm_bench else args.method,
        "lm_model": lm_model or "none",
        "total_target": args.requests,
        "completed": stats.completed,
        "concurrency": args.concurrency,
        "ramp_up_s": args.ramp_up,
        "duration_s": round(duration, 2),
        "throughput_rps": round(throughput, 2),
        "data_received_mb": round(mb_total, 2),
        "errors_total": stats.error_count,
        "errors_breakdown": dict(stats.errors),
        "status_codes": dict(sorted(stats.status_codes.items())),
        "latency_ms": {
            "min": round(min(stats.latencies_ms), 1) if stats.latencies_ms else 0.0,
            "avg": round(avg_latency, 1),
            "p50": round(stats.percentile(50), 1),
            "p95": round(stats.percentile(95), 1),
            "p99": round(stats.percentile(99), 1),
            "max": round(max(stats.latencies_ms), 1) if stats.latencies_ms else 0.0,
        },
    }
    if args.lm_bench:
        report["tokens_generated"] = stats.tokens_generated
        report["tokens_per_sec"] = round(stats.tokens_generated / duration, 2)
    return report


def print_report(report: dict) -> None:
    lat = report["latency_ms"]
    print("\n\n" + "=" * 58)
    print("LOAD TEST RESULTS")
    print("=" * 58)
    print(f"Mode               : {report['mode']}")
    print(f"Target URL         : {report['method']} {report['target_url']}")
    if report["lm_model"] != "none":
        print(f"LM Studio Model    : {report['lm_model']}")
    print(f"Concurrency / Ramp : {report['concurrency']} workers / {report['ramp_up_s']}s")
    print(f"Duration           : {report['duration_s']:.2f}s")
    print(f"Requests completed : {report['completed']} / {report['total_target']}")
    print(f"Avg throughput     : {report['throughput_rps']:.2f} req/s")
    if "tokens_per_sec" in report:
        print(
            f"Tokens generated   : {report['tokens_generated']} "
            f"({report['tokens_per_sec']:.2f} tok/s)"
        )
    print(f"Data received      : {report['data_received_mb']:.2f} MB")
    print(f"Errors             : {report['errors_total']} {report['errors_breakdown']}")
    print(f"Status codes       : {report['status_codes']}")
    print("-" * 58)
    print(
        f"Latency (ms)       : min={lat['min']} | avg={lat['avg']} | "
        f"p50={lat['p50']} | p95={lat['p95']} | p99={lat['p99']} | max={lat['max']}"
    )
    print("=" * 58)


async def run(args: argparse.Namespace) -> None:
    timeout = aiohttp.ClientTimeout(total=args.timeout)
    connector = aiohttp.TCPConnector(
        limit=args.concurrency,
        limit_per_host=args.concurrency,
        ttl_dns_cache=300,
        ssl=not args.insecure,
        family=socket.AF_INET,  # Avoid Windows IPv6 timeout hangs
    )

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        # 1. Connect to LM Studio if analysis or benchmark mode is enabled
        lm_model = args.model
        if args.lm_analyze or args.lm_bench:
            if not lm_model:
                detected = await lm_get_model(session, args.lm_url)
                if detected:
                    lm_model = detected
                    print(f"[LM Studio] Connected. Active model: {lm_model}")
                else:
                    print(
                        f"[LM Studio] Could not reach {args.lm_url}/models. "
                        "Make sure LM Studio Local Server is started."
                    )
                    if args.lm_bench:
                        return
                    args.lm_analyze = False

        # 2. Pre-flight check for HTTP targets
        if not args.lm_bench and not args.skip_preflight:
            print(f"[Pre-flight] Checking {args.url} ...")
            try:
                async with session.head(
                    args.url,
                    headers=DEFAULT_HEADERS,
                    timeout=aiohttp.ClientTimeout(total=min(args.timeout, 10)),
                ) as resp:
                    print(f"[Pre-flight] OK (HTTP {resp.status})")
            except Exception as exc:
                print(
                    f"[Pre-flight] FAILED ({type(exc).__name__}: {exc}). "
                    "Use --skip-preflight to run anyway."
                )
                return

        # 3. Run load test
        queue: asyncio.Queue = asyncio.Queue()
        for _ in range(args.requests):
            queue.put_nowait(1)

        stats = Stats(total_target=args.requests)
        limiter = RateLimiter(args.rate) if args.rate > 0 else None

        target_label = f"{args.lm_url.rstrip('/')}/chat/completions" if args.lm_bench else args.url
        print(
            f"Starting test -> {target_label} | requests={args.requests}, "
            f"concurrency={args.concurrency}, ramp_up={args.ramp_up}s, "
            f"rate={args.rate or 'unlimited'} req/s"
        )

        stop_event = asyncio.Event()
        reporter = asyncio.create_task(progress_reporter(stats, stop_event, args.lm_bench))

        tasks = []
        for i in range(args.concurrency):
            delay = (args.ramp_up / args.concurrency) * i if args.ramp_up > 0 else 0.0
            tasks.append(
                asyncio.create_task(
                    worker(delay, queue, session, limiter, args, lm_model, stats)
                )
            )
        await asyncio.gather(*tasks)

        stop_event.set()
        await reporter

        # 4. Build & display report
        report = build_report(args, stats, lm_model)
        print_report(report)

        if args.json_out:
            with open(args.json_out, "w", encoding="utf-8") as f:
                json.dump(report, f, indent=2)
            print(f"Saved JSON report to: {args.json_out}")

        # 5. Ask LM Studio to analyze the report
        if args.lm_analyze and lm_model:
            print("\n[LM Studio] Analyzing results...")
            analysis = await lm_analyze_report(session, args.lm_url, lm_model, report)
            print("-" * 58)
            print("LM STUDIO ANALYSIS")
            print("-" * 58)
            print(analysis)
            print("=" * 58)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Async Load Tester + LM Studio Integration")
    parser.add_argument("--url", default="https://rvstechsolution.com/", help="Target HTTP URL")
    parser.add_argument("--method", default="GET", choices=["GET", "HEAD", "POST"])
    parser.add_argument("-n", "--requests", type=int, default=100, help="Total requests")
    parser.add_argument("-c", "--concurrency", type=int, default=10, help="Concurrent workers")
    parser.add_argument("--ramp-up", type=float, default=2.0, help="Ramp-up seconds")
    parser.add_argument("--rate", type=float, default=0.0, help="Max req/s (0 = unlimited)")
    parser.add_argument("--timeout", type=float, default=15.0, help="Per-request timeout (s)")
    parser.add_argument("--retries", type=int, default=1, help="Retries on transient errors")
    parser.add_argument("--insecure", action="store_true", help="Disable SSL verification")
    parser.add_argument("--skip-preflight", action="store_true", help="Skip initial HEAD check")
    parser.add_argument("--json-out", default="", help="Optional path to save JSON report")

    # LM Studio options
    parser.add_argument(
        "--lm-url",
        default="http://127.0.0.1:1234/v1",
        help="LM Studio Local Server OpenAI-compatible base URL",
    )
    parser.add_argument("--model", default="", help="Model ID (auto-detected if omitted)")
    parser.add_argument(
        "--lm-analyze",
        action="store_true",
        help="Send test results to LM Studio for automatic analysis",
    )
    parser.add_argument(
        "--lm-bench",
        action="store_true",
        help="Benchmark LM Studio /chat/completions instead of --url",
    )
    parser.add_argument(
        "--lm-prompt",
        default="Explain HTTP keep-alive in two short sentences.",
        help="Prompt used when --lm-bench is enabled",
    )
    parser.add_argument(
        "--lm-max-tokens",
        type=int,
        default=128,
        help="Max tokens per request in --lm-bench mode",
    )
    return parser.parse_args()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(run(parse_args()))
    except KeyboardInterrupt:   
        print("\nTest interrupted by user.")