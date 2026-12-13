# Async Job Queue & Reliable Webhook Engine

A lightweight, multi-threaded background task queue and HTTP API built from scratch using only the Python standard library and SQLite. Designed to demonstrate core backend reliability patterns: idempotency, persistence, exponential backoff retries, and Dead-Letter Queue (DLQ) routing.

## Features

- **Persistent Storage (`store.py`):** Thread-safe SQLite storage (`jobs.db`) tracking job payloads, attempt counts, errors, and lifecycle states (`PENDING`, `RUNNING`, `SUCCEEDED`, `DEAD_LETTER`).
- **Idempotency Protection:** Enforces unique `idempotency_key` constraints so duplicate client retries return the existing job without re-enqueuing work.
- **Concurrent Worker Pool (`worker.py`):** Background daemon threads process queued jobs asynchronously and recover unfinished `PENDING`/`RUNNING` jobs on startup.
- **Exponential Backoff & DLQ:** Failed jobs automatically retry with exponential backoff ($1\text{s}, 2\text{s}, 4\text{s}, \dots$) until `max_retries` is reached, then move to `DEAD_LETTER` for inspection.
- **Zero External Dependencies (`api.py`, `main.py`):** Built with `http.server.ThreadingHTTPServer`, `threading`, `queue`, and `sqlite3`.

## Project Structure

```text
async_job_queue/
├── main.py         # Entry point starting the worker pool and HTTP server
├── api.py          # REST API request handlers
├── worker.py       # Worker threads, task handlers, and retry scheduler
├── store.py        # Thread-safe SQLite persistence layer
├── test_queue.py   # Automated unit tests
└── README.md