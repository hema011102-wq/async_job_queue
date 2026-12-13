from http.server import ThreadingHTTPServer

from api import create_handler
from store import JobStore
from worker import WorkerPool


def main() -> None:
    store = JobStore("jobs.db")
    pool = WorkerPool(store=store, num_workers=3, base_backoff_sec=1.0)
    pool.start()

    server = ThreadingHTTPServer(("127.0.0.1", 8080), create_handler(store, pool))
    print("Task Queue API running on http://127.0.0.1:8080")
    print("Endpoints: POST /jobs | GET /jobs/<id> | GET /dlq | GET /stats")
    print("Press Ctrl+C to stop.")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down workers...")
        server.server_close()
        pool.stop()


if __name__ == "__main__":
    main()