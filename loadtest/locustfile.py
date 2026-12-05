from locust import HttpUser, task, between
import json
import random
import time


class MetricsUser(HttpUser):
    wait_time = between(0.01, 0.05)

    @task
    def post_metric(self):
        payload = {
            "timestamp": int(time.time()),          
            "cpu": round(random.uniform(10.0, 90.0), 2),
            "rps": random.randint(50, 500),
        }

        with self.client.post(
            "/metrics",
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
            catch_response=True,                     
        ) as response:
            if response.status_code == 202:          
                response.success()
            elif response.status_code == 400:        
                response.failure(f"400 Invalid JSON: {response.text[:100]}")
            else:
                response.failure(
                    f"Unexpected status {response.status_code}: {response.text[:100]}"
                )