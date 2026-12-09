"""Mixed traffic over real HTTP: 85% redirects, 15% creates.

Only 302 and 201 count as success, so a 429 is a failure. Start the cluster with
docker-compose.loadtest.yml, or most requests from one machine will be rate limited.

    locust -f load_test/locustfile.py --headless -u 100 -r 50 -t 60s --host http://localhost
"""
import random

from locust import HttpUser, between, events, task
import requests

codes = []


@events.test_start.add_listener
def seed_urls(environment, **kwargs):
    """Creates the links to redirect to, outside the measured traffic."""
    if type(environment.runner).__name__ == "MasterRunner":
        return
    for i in range(100):
        res = requests.post(
            f"{environment.host}/shorten", json={"long_url": f"https://example.com/seed/{i}"}, timeout=10
        )
        res.raise_for_status()
        codes.append(res.json()["short_code"])


class URLShortenerUser(HttpUser):
    wait_time = between(0.05, 0.2)

    def _expect(self, status, method, path, **kwargs):
        with self.client.request(
            method, path, allow_redirects=False, catch_response=True, **kwargs
        ) as res:
            if res.status_code == status:
                res.success()
            else:
                res.failure(f"HTTP {res.status_code}")

    @task(85)
    def redirect(self):
        self._expect(302, "GET", f"/{random.choice(codes)}", name="GET /{code}")

    @task(15)
    def create(self):
        url = f"https://example.com/item/{random.randint(1, 10**9)}"
        self._expect(201, "POST", "/shorten", json={"long_url": url}, name="POST /shorten")
