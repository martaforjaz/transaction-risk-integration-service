"""Test-only disturbance profile. Key faults by ordinal, not by wall time."""
from http.server import ThreadingHTTPServer
from threading import Lock
from time import sleep
from runpy import run_path

WINDOWS = [(2000, 2192), (8000, 8192)]


def impaired(index):
    return any(lo <= index < hi for lo, hi in WINDOWS)


def fail_once(index):
    return impaired(index) and index % 3 == 0


if __name__ == "__main__":
    base = run_path("/app/mock-risk.py")["Handler"]
    seen = set()
    lock = Lock()

    class IntermittentRisk(base):
        def do_POST(self):
            key = self.headers["Idempotency-Key"]
            index = int(key[-8:], 16)
            if impaired(index):
                with lock:
                    first = key not in seen
                    seen.add(key)
                if first:
                    sleep((18 + index % 5) / 1000)
                    if fail_once(index):
                        self.read_body()
                        self.send_response(503)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
            super().do_POST()

    ThreadingHTTPServer.request_queue_size = 64
    ThreadingHTTPServer(("0.0.0.0", 8090), IntermittentRisk).serve_forever()
