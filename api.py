import json
from http.server import BaseHTTPRequestHandler
from typing import Any, Dict, Type
from urllib.parse import urlparse

from store import JobStore
from worker import HANDLERS, WorkerPool


def create_handler(store: JobStore, pool: WorkerPool) -> Type[BaseHTTPRequestHandler]:
    class JobAPIHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, data: Dict[str, Any]) -> None:
            body = json.dumps(data, indent=2).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            if path != "/jobs":
                self._send_json(404, {"error": "Not found"})
                return

            try:
                content_length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(content_length).decode("utf-8")
                data = json.loads(raw_body) if raw_body else {}
            except Exception:
                self._send_json(400, {"error": "Invalid JSON body"})
                return

            task_type = data.get("task_type")
            payload = data.get("payload", {})
            idempotency_key = data.get("idempotency_key")
            max_retries = int(data.get("max_retries", 3))

            if task_type not in HANDLERS:
                self._send_json(
                    400,
                    {"error": f"Invalid task_type. Supported: {list(HANDLERS.keys())}"},
                )
                return

            if not isinstance(payload, dict):
                self._send_json(400, {"error": "'payload' must be a JSON object"})
                return

            job, created = store.create_or_get_job(
                task_type=task_type,
                payload=payload,
                idempotency_key=idempotency_key,
                max_retries=max_retries,
            )
            if created:
                pool.enqueue(job["id"])

            self._send_json(201 if created else 200, {"created": created, "job": job})

        def do_GET(self) -> None:
            path = urlparse(self.path).path

            if path == "/dlq":
                self._send_json(200, {"dead_letter_jobs": store.get_dlq()})
                return

            if path == "/stats":
                stats = store.get_stats()
                stats["in_memory_queue_approx"] = pool.task_queue.qsize()
                self._send_json(200, stats)
                return

            if path.startswith("/jobs/"):
                job_id = path.split("/jobs/", 1)[1].strip()
                job = store.get_job(job_id)
                if not job:
                    self._send_json(404, {"error": "Job not found"})
                    return
                self._send_json(200, {"job": job})
                return

            self._send_json(404, {"error": "Not found"})

    return JobAPIHandler