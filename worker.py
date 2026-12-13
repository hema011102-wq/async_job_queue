import queue
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict

from store import JobStore


def handle_email(payload: Dict[str, Any]) -> None:
    if payload.get("fail"):
        raise RuntimeError("Simulated SMTP timeout")
    time.sleep(0.2)


def handle_webhook(payload: Dict[str, Any]) -> None:
    if payload.get("fail"):
        raise RuntimeError("Simulated downstream webhook failure")
    url = payload.get("url")
    if not url:
        raise ValueError("Missing 'url' in webhook payload")
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=5) as resp:
        if resp.status >= 400:
            raise RuntimeError(f"Webhook returned HTTP {resp.status}")


HANDLERS: Dict[str, Callable[[Dict[str, Any]], None]] = {
    "email": handle_email,
    "webhook": handle_webhook,
}


class WorkerPool:
    def __init__(
        self,
        store: JobStore,
        num_workers: int = 3,
        base_backoff_sec: float = 1.0,
    ) -> None:
        self.store = store
        self.num_workers = num_workers
        self.base_backoff_sec = base_backoff_sec
        self.task_queue: "queue.Queue[str]" = queue.Queue()
        self._stop_event = threading.Event()
        self._threads = []

    def start(self) -> None:
        for job_id in self.store.get_pending_ids():
            self.task_queue.put(job_id)

        for i in range(self.num_workers):
            t = threading.Thread(target=self._worker_loop, name=f"worker-{i}", daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        self._stop_event.set()
        for t in self._threads:
            t.join(timeout=2.0)

    def enqueue(self, job_id: str) -> None:
        self.task_queue.put(job_id)

    def _schedule_delayed_requeue(self, job_id: str, delay_sec: float) -> None:
        def _requeue() -> None:
            if not self._stop_event.wait(delay_sec):
                self.task_queue.put(job_id)

        threading.Thread(target=_requeue, daemon=True).start()

    def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                job_id = self.task_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                job = self.store.get_job(job_id)
                if not job or job["status"] in ("SUCCEEDED", "DEAD_LETTER"):
                    continue

                self.store.mark_running(job_id)
                handler = HANDLERS.get(job["task_type"])
                if not handler:
                    raise ValueError(f"Unsupported task_type: {job['task_type']}")

                handler(job["payload"])
                self.store.mark_succeeded(job_id)
            except Exception as exc:
                updated = self.store.mark_retry_or_dlq(job_id, str(exc))
                if updated["status"] == "PENDING":
                    delay = self.base_backoff_sec * (2 ** (updated["attempts"] - 1))
                    self._schedule_delayed_requeue(job_id, delay)
            finally:
                self.task_queue.task_done()
                