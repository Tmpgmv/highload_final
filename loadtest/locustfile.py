from locust import HttpUser, task, between
import json
import random
import time

class MetricsUser(HttpUser):
    wait_time = between(0.001, 0.01)   # ~100-1000 RPS на пользователя

    @task
    def post_metric(self):
        payload = {
            "timestamp": int(time.time()),
            "cpu": round(random.uniform(10.0, 90.0), 2),
            "rps": random.randint(50, 500),
        }
        self.client.post(
            "/metrics",
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
        )