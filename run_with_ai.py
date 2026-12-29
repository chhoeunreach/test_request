import argparse
import json
import subprocess
import sys
import urllib.request
from datetime import datetime
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
K6_EXE = r"C:\Program Files\k6\k6.exe"
K6_SCRIPT = str(BASE_DIR / "k6_pro.js")
REPORT_DIR = BASE_DIR / "k6_reports"
DEFAULT_LM_URLS = ["http://127.0.0.1:1235/v1", "http://127.0.0.1:1234/v1"]


def detect_lm_studio(preferred_url: str):
    urls = [preferred_url] + [u for u in DEFAULT_LM_URLS if u != preferred_url]
    for url in urls:
        try:
            with urllib.request.urlopen(f"{url.rstrip('/')}/models", timeout=4) as r:
                models = json.loads(r.read().decode("utf-8")).get("data", [])
                if models:
                    return url.rstrip("/"), models[0]["id"]
        except Exception:
            continue
    return None, None


def ask_lm_studio(lm_url: str, report: dict, prev_report: dict | None = None) -> str:
    resolved_url, model_id = detect_lm_studio(lm_url)
    if not resolved_url:
        return "[LM Studio unavailable on ports 1235/1234 or no model loaded]"

    prompt_data = {"current": report}
    if prev_report:
        prompt_data["previous"] = prev_report

    instruction = (
        "Analyze this k6 load test report in 5 concise bullet points:\n"
        "1. Overall health (error rate, 403/429 blocks, 5xx, timeouts)\n"
        "2. CDN cache effectiveness (hit rate, cached vs origin latency)\n"
        "3. Slowest routes/bottlenecks\n"
        "4. Comparison vs previous run (if provided)\n"
        "5. Exact next k6 command flags to run"
    )

    payload = {
        "model": model_id,
        "messages": [
            {
                "role": "system",
                "content": "You are a senior web performance engineer. Be direct, technical, and concise.",
            },
            {
                "role": "user",
                "content": f"{instruction}\n\n{json.dumps(prompt_data, indent=2)}",
            },
        ],
        "temperature": 0.2,
        "max_tokens": 550,
    }
    try:
        req = urllib.request.Request(
            f"{resolved_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=120) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return f"[Model: {model_id} @ {resolved_url}]\n" + data["choices"][0]["message"]["content"].strip()
    except Exception as exc:
        return f"[LM Studio request failed: {type(exc).__name__}]"


def print_comparison(curr: dict, prev: dict):
    def delta(new, old):
        diff = new - old
        sign = "+" if diff > 0 else ""
        return f"{old} -> {new} ({sign}{diff:.1f})"

    print("\n--- BEFORE vs AFTER COMPARISON ---")
    print(f"RPS          : {delta(curr.get('rps', 0), prev.get('rps', 0))}")
    print(f"Error Rate % : {delta(curr.get('error_rate_pct', 0), prev.get('error_rate_pct', 0))}")
    print(f"Cache Hit %  : {delta(curr.get('cdn_cache_hit_pct', 0), prev.get('cdn_cache_hit_pct', 0))}")
    c_lat, p_lat = curr.get("latency_ms", {}), prev.get("latency_ms", {})
    print(f"Avg ms       : {delta(c_lat.get('avg', 0), p_lat.get('avg', 0))}")
    print(f"P95 ms       : {delta(c_lat.get('p95', 0), p_lat.get('p95', 0))}")
    print("----------------------------------")


def main():
    p = argparse.ArgumentParser(description="Run k6_pro.js v2 + LM Studio analysis")
    p.add_argument("--url", default="https://rvstechsolution.com")
    p.add_argument("--vus", type=int, default=10)
    p.add_argument("--duration", default="30s")
    p.add_argument("--ramp-up", default="15s")
    p.add_argument("--think-min", type=float, default=1.0)
    p.add_argument("--think-max", type=float, default=2.5)
    p.add_argument("--mode", choices=["crawl", "single"], default="crawl")
    p.add_argument("--path", default="/")
    p.add_argument("--max-p95", type=int, default=20000)
    p.add_argument("--max-err", type=float, default=0.35)
    p.add_argument("--abort", choices=["true", "false"], default="true")
    p.add_argument("--out", default="")
    p.add_argument("--compare", default="", help="Path to a previous JSON report")
    p.add_argument("--lm-url", default="http://127.0.0.1:1235/v1")
    p.add_argument("--no-ai", action="store_true")
    args = p.parse_args()

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_file = args.out or str(REPORT_DIR / f"k6_{args.vus}vus_{ts}.json")

    cmd = [
        K6_EXE,
        "run",
        "-e", f"TARGET={args.url}",
        "-e", f"VUS={args.vus}",
        "-e", f"DURATION={args.duration}",
        "-e", f"RAMP_UP={args.ramp_up}",
        "-e", f"THINK_MIN={args.think_min}",
        "-e", f"THINK_MAX={args.think_max}",
        "-e", f"MODE={args.mode}",
        "-e", f"PATH={args.path}",
        "-e", f"MAX_P95={args.max_p95}",
        "-e", f"MAX_ERR={args.max_err}",
        "-e", f"ABORT={args.abort}",
        "-e", f"OUT={out_file}",
        K6_SCRIPT,
    ]

    print("Running:", " ".join(cmd))
    subprocess.run(cmd, check=False)

    out_path = Path(out_file)
    if not out_path.exists():
        print(f"[Error] {out_path} not found.")
        sys.exit(1)

    report = json.loads(out_path.read_text(encoding="utf-8"))
    # Keep a latest copy for quick referencing
    latest_path = REPORT_DIR / "latest.json"
    prev_report = None

    if args.compare:
        comp_path = Path(args.compare)
        if comp_path.exists():
            prev_report = json.loads(comp_path.read_text(encoding="utf-8"))
            print_comparison(report, prev_report)
    elif latest_path.exists():
        prev_report = json.loads(latest_path.read_text(encoding="utf-8"))
        print_comparison(report, prev_report)

    latest_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if not args.no_ai:
        print("\n[LM Studio] Analyzing report...")
        print("-" * 58)
        print(ask_lm_studio(args.lm_url, report, prev_report))
        print("=" * 58)


if __name__ == "__main__":
    main()
