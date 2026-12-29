"""
load_test.py — Locust-based browser-like load test.

Simulates real users browsing a set of pages with think-time between requests.
Use it as a Locust locustfile:

    # Web UI (interactive):
    locust -f load_test.py --host http://127.0.0.1:8000

    # Headless run:
    locust -f load_test.py --host http://127.0.0.1:8000 \
        --headless -u 20 -r 5 -t 30s

FOR AUTHORIZED SANDBOX / OWN-INFRASTRUCTURE TESTING ONLY.
"""

import os
import random

from locust import HttpUser, task, between

# Target host can be overridden with the LOCUST_HOST env var or --host flag.
DEFAULT_HOST = os.environ.get("LOCUST_HOST", "https://rvstechsolution.com")

PAGES = [
    "/",
    "/pricing",
    "/documentation",
    "/loan-calculator",
    "/login",
]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.0 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
]


class FexRetailUser(HttpUser):
    """Simulates a visitor browsing random pages with 1-2s think time."""

    wait_time = between(1, 2)
    host = DEFAULT_HOST

    def on_start(self):
        self.headers = {
            "User-Agent": random.choice(USER_AGENTS),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }

    @task
    def view_pages(self):
        path = random.choice(PAGES)
        self.client.get(path, headers=self.headers, name=path)

    @task(2)
    def view_home(self):
        self.client.get("/", headers=self.headers, name="/ (home)")