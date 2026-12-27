"""Read-only MiniBank development dashboard. Uses only the Python standard library."""

import argparse
import json
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from time import monotonic
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
PREPARED = Path(os.getenv("UI_PREPARED_DIR", HERE.parent / "data" / "prepared"))
STATUS = Path(os.getenv("UI_STATUS_DIR", HERE.parent / "data" / "source-status"))
DELTA = Path(os.getenv("UI_DELTA_DIR", HERE.parent / "data" / "lake"))
COMPOSE = os.getenv("UI_NETWORK") == "compose"
HTTP = build_opener(ProxyHandler({}))
PROBES = ThreadPoolExecutor(max_workers=9)
PROBE_LOCK = Lock()
PENDING = {}
CHECKS = {}
STATIC = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/feed.js": ("feed.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}
JOBS = ("prepare-data", "core-banking", "card-gateway", "settlement-file")
FEEDS = ("card-gateway", "core-banking", "settlement-file", "fx-rate-api", "credit-bureau-api")
DATASETS = ("card_transactions", "transfers", "customers", "cards", "credit_scores")


def read_object(path, limit=64_000):
    try:
        with path.open("rb") as stream:
            data = stream.read(limit)
        value = json.loads(data)
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def endpoint(name, network_port, host_port, health_path=None):
    address, port = (name, network_port) if COMPOSE else ("127.0.0.1", host_port)
    if port is None:
        return {"state": "unavailable"}
    try:
        if health_path:
            with HTTP.open(f"http://{address}:{port}{health_path}", timeout=0.7) as response:
                if name == "auth-log-shipper":
                    metrics = json.load(response).get("output", {}).get("kafka.0", {})
                    return {"state": "online", "records": metrics.get("proc_records", 0)}
                if name == "airflow":
                    scheduler = json.load(response).get("scheduler", {})
                    return {"state": "online" if scheduler.get("status") == "healthy" else "waiting"}
        else:
            with socket.create_connection((address, port), timeout=0.55):
                pass
        return {"state": "online"}
    except (OSError, ValueError, AttributeError):
        return {"state": "offline"}


def service_status():
    ports = [
        ("postgres", 5432, int(os.getenv("MINIBANK_POSTGRES_PORT", "5432"))),
        ("kafka", 19092, int(os.getenv("MINIBANK_KAFKA_PORT", "9092"))),
        ("auth-log-shipper", 2020, None, "/api/v1/metrics"),
        ("fx-rate-api", 8000, int(os.getenv("MINIBANK_FX_PORT", "8001")), "/health"),
        ("credit-bureau-api", 8000, int(os.getenv("MINIBANK_CREDIT_PORT", "8002")), "/health"),
        ("seaweedfs", 8333, int(os.getenv("MINIBANK_S3_PORT", "8333")), "/healthz"),
        ("airflow", 8080, int(os.getenv("MINIBANK_AIRFLOW_PORT", "8080")), "/health"),
    ]
    with PROBE_LOCK:
        now = monotonic()
        services = {}
        for args in ports:
            name = args[0]
            current = PENDING.get(name)
            if current is not None and current.done():
                CHECKS[name] = (now, current.result())
                del PENDING[name]
            checked_at, result = CHECKS.get(name, (float("-inf"), {"state": "checking"}))
            if name not in PENDING and now - checked_at >= 4:
                PENDING[name] = PROBES.submit(endpoint, *args)
            services[name] = result
        return services


def snapshot():
    services = service_status()
    manifest = read_object(PREPARED / "manifest.json")
    raw = manifest.get("outputs", {})
    datasets = {name: raw[name] for name in DATASETS if name in raw and isinstance(raw[name], dict)}
    jobs = {name: read_object(STATUS / f"{name}.json") for name in JOBS}
    try:
        spark_ready = any((DELTA / "smoke" / "delta" / "_delta_log").glob("*.json"))
    except OSError:
        spark_ready = False
    return {
        "updated": datetime.now(timezone.utc).isoformat(),
        "network": "compose" if COMPOSE else "local",
        "datasets": datasets,
        "jobs": jobs,
        "services": services,
        "delta_smoke": spark_ready,
    }


def live_feed():
    """The latest records each source emitted. Labels never reach the sources, so none appear here."""
    streams = {}
    for name in FEEDS:
        feed = read_object(STATUS / f"{name}.recent.json", limit=2_000_000)
        streams.update(feed.get("streams", {}))
    return {"updated": datetime.now(timezone.utc).isoformat(), "streams": streams}


class Handler(BaseHTTPRequestHandler):
    def send_body(self, body, mime, status=200):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/api/status":
            self.send_body(json.dumps(snapshot(), ensure_ascii=False).encode("utf-8"), "application/json")
        elif path == "/api/feed":
            self.send_body(json.dumps(live_feed(), ensure_ascii=False).encode("utf-8"), "application/json")
        elif path == "/health":
            self.send_body(b'{"status":"ok"}', "application/json")
        elif path == "/favicon.ico":
            self.send_body(b"", "image/x-icon", 204)
        elif path in STATIC:
            name, mime = STATIC[path]
            self.send_body((HERE / "static" / name).read_bytes(), mime)
        else:
            self.send_body(b"Not found", "text/plain; charset=utf-8", 404)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    with ThreadingHTTPServer((args.host, args.port), Handler) as server:
        print(f"MiniBank UI http://{args.host}:{args.port}", flush=True)
        server.serve_forever()
