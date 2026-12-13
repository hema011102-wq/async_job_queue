import os
import tempfile
import time
import unittest

from store import JobStore
from worker import WorkerPool


class TestAsyncJobQueue(unittest.TestCase):
    def setUp(self) -> None:
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        self.store = JobStore(self.db_path)
        self.pool = WorkerPool(store=self.store, num_workers=2, base_backoff_sec=0.1)
        self.pool.start()

    def tearDown(self) -> None:
        self.pool.stop()
        time.sleep(0.1)
        if os.path.exists(self.db_path):
            try:
                os.remove(self.db_path)
            except PermissionError:
                pass

    def test_idempotency_returns_same_job(self) -> None:
        job1, created1 = self.store.create_or_get_job(
            task_type="email",
            payload={"to": "a@example.com"},
            idempotency_key="idem-1",
        )
        job2, created2 = self.store.create_or_get_job(
            task_type="email",
            payload={"to": "a@example.com"},
            idempotency_key="idem-1",
        )
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(job1["id"], job2["id"])

    def test_retries_and_moves_to_dlq(self) -> None:
        job, created = self.store.create_or_get_job(
            task_type="webhook",
            payload={"url": "https://example.com/hook", "fail": True},
            max_retries=2,
        )
        self.assertTrue(created)
        self.pool.enqueue(job["id"])

        time.sleep(0.6)
        updated = self.store.get_job(job["id"])
        self.assertIsNotNone(updated)
        assert updated is not None
        self.assertEqual(updated["status"], "DEAD_LETTER")
        self.assertEqual(updated["attempts"], 2)
        self.assertEqual(len(self.store.get_dlq()), 1)


if __name__ == "__main__":
    unittest.main()