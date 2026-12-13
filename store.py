import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobStore:
    def __init__(self, db_path: str = "jobs.db") -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE,
                    task_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def _row_to_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "id": row["id"],
            "idempotency_key": row["idempotency_key"],
            "task_type": row["task_type"],
            "payload": json.loads(row["payload"]),
            "status": row["status"],
            "attempts": row["attempts"],
            "max_retries": row["max_retries"],
            "last_error": row["last_error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def create_or_get_job(
        self,
        task_type: str,
        payload: Dict[str, Any],
        idempotency_key: Optional[str] = None,
        max_retries: int = 3,
    ) -> Tuple[Dict[str, Any], bool]:
        with self._lock, self._connect() as conn:
            if idempotency_key:
                existing = conn.execute(
                    "SELECT * FROM jobs WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing:
                    return self._row_to_dict(existing), False

            now = utc_now_iso()
            job_id = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO jobs (
                    id, idempotency_key, task_type, payload, status,
                    attempts, max_retries, last_error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'PENDING', 0, ?, NULL, ?, ?)
                """,
                (
                    job_id,
                    idempotency_key,
                    task_type,
                    json.dumps(payload),
                    max_retries,
                    now,
                    now,
                ),
            )
            conn.commit()
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row_to_dict(row), True

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row_to_dict(row) if row else None

    def mark_running(self, job_id: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                UPDATE jobs
                SET status = 'RUNNING', attempts = attempts + 1, updated_at = ?
                WHERE id = ?
                """,
                (utc_now_iso(), job_id),
            )
            conn.commit()

    def mark_succeeded(self, job_id: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                UPDATE jobs
                SET status = 'SUCCEEDED', last_error = NULL, updated_at = ?
                WHERE id = ?
                """,
                (utc_now_iso(), job_id),
            )
            conn.commit()

    def mark_retry_or_dlq(self, job_id: str, error_msg: str) -> Dict[str, Any]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            attempts = row["attempts"]
            max_retries = row["max_retries"]
            next_status = "DEAD_LETTER" if attempts >= max_retries else "PENDING"
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (next_status, error_msg, utc_now_iso(), job_id),
            )
            conn.commit()
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row_to_dict(updated)

    def get_dlq(self) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status = 'DEAD_LETTER' ORDER BY updated_at DESC"
            ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def get_pending_ids(self) -> List[str]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT id FROM jobs WHERE status IN ('PENDING', 'RUNNING') ORDER BY created_at ASC"
            ).fetchall()
            return [r["id"] for r in rows]

    def get_stats(self) -> Dict[str, Any]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
            ).fetchall()
            counts = {r["status"]: r["cnt"] for r in rows}
            total = sum(counts.values())
            return {"counts": counts, "total_jobs": total}