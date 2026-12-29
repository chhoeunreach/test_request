from locust import HttpUser, task, between
import random

class FexRetailUser(HttpUser):
    wait_time = between(1, 2)
    host = "https://rvstechsolution.com/"

    @task
    def view_pages(self):
        path = random.choice(["/", "/pricing", "/documentation", "/loan-calculator", "/login"])
        self.client.get(path, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/122.0.0.0",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        })
d test results to LM Studio for automatic analysis",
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
        print("\nTest interrupted by user.")d test results to LM Studio for automatic analysis",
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