"""The same traffic as loadtest/run.py, for locust against a RUNNING connector-service (not part of the test suite).

    uvx locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://127.0.0.1:8011

Point the service at a fake MCP server that takes 300 ms per tool call (tests/fakes/fake_mcp_server.py with tool_delay_s=0.3,
a catalogue whose MCP URL is that server) and seed 50 users with connections (scripts/dev_seed.py, or the same inserts as
loadtest/run.py). 80% tools/list and 20% tools/call, with 1-2 s of think time like a chat user.
"""

import os
import random
import uuid

from locust import HttpUser, between, task

LLM_TOKEN = os.environ.get("CONNECTOR_LLM_TOKEN", "dev-llm-connector-token")


class ChatUser(HttpUser):
    wait_time = between(1.0, 2.0)

    def on_start(self) -> None:
        # one id per simulated user; seed these ids (and a connection each) before the run, or set LOADTEST_USER_IDS
        ids = os.environ.get("LOADTEST_USER_IDS", "").split(",")
        self.user_id = random.choice([i for i in ids if i]) if any(ids) else str(uuid.uuid4())
        self.headers = {"Authorization": f"Bearer {LLM_TOKEN}"}

    @task(8)
    def list_tools(self) -> None:
        self.client.post(
            "/internal/v1/tools/list",
            json={"user_id": self.user_id},
            headers=self.headers,
            name="tools/list",
        )

    @task(2)
    def call_tool(self) -> None:
        self.client.post(
            "/internal/v1/tools/call",
            json={
                "user_id": self.user_id,
                "tool": "notion__search",
                "args": {"query": "quarterly plans"},
            },
            headers=self.headers,
            name="tools/call",
        )
