"""Transport adapters: HTTP, Mail, JMS, VFS, FIX."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from typing import Any

from engine import MediationEngine


class HTTPTransport:
    """Real embedded HTTP server forwarding requests to the MediationEngine."""

    def __init__(self, engine: MediationEngine, host: str = "127.0.0.1", port: int = 8280) -> None:
        self.engine = engine
        self.host = host
        self.port = port
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def _make_handler(self):
        engine = self.engine

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # quiet
                return

            def do_GET(self) -> None:
                if self.path == "/jmx":
                    body = json.dumps(engine.jmx.snapshot(), indent=2).encode("utf-8")
                    self._send(200, body, "application/json")
                elif self.path == "/doc":
                    body = json.dumps(engine.get_doc(), indent=2, ensure_ascii=False).encode("utf-8")
                    self._send(200, body, "application/json")
                elif self.path == "/logs":
                    body = json.dumps(engine.db.recent(20), indent=2, ensure_ascii=False).encode("utf-8")
                    self._send(200, body, "application/json")
                else:
                    self._send(404, b'{"error":"Use POST /services/<proxy>, GET /jmx, /doc, /logs"}', "application/json")

            def do_POST(self) -> None:
                if not self.path.startswith("/services/"):
                    self._send(404, b'{"error":"Unknown route"}', "application/json")
                    return
                proxy_name = self.path.split("/services/", 1)[1].strip("/")
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length) if length else b""
                content_type = self.headers.get("Content-Type", "application/json")
                accept = self.headers.get("Accept")
                if not accept or accept == "*/*":
                    accept = content_type
                headers = {k: v for k, v in self.headers.items()}
                resp_bytes, status, _ = engine.dispatch(
                    proxy_name=proxy_name,
                    raw_body=raw_body,
                    content_type=content_type,
                    accept_type=accept,
                    transport="HTTP",
                    headers=headers,
                )
                self._send(status, resp_bytes, accept)

            def _send(self, status: int, body: bytes, ctype: str) -> None:
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        return Handler

    def start(self) -> None:
        self._server = ThreadingHTTPServer((self.host, self.port), self._make_handler())
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()


class MailTransport:
    """Simulated Mail transport reading queued email bodies."""

    def __init__(self, engine: MediationEngine, proxy_name: str, api_key: str) -> None:
        self.engine = engine
        self.proxy_name = proxy_name
        self.api_key = api_key
        self.inbox: Queue[str] = Queue()

    def receive_email(self, subject: str, body: str) -> None:
        self.inbox.put(f"Subject: {subject}\n{body}")

    def poll_once(self) -> list[tuple[bytes, int]]:
        results = []
        while not self.inbox.empty():
            raw = self.inbox.get()
            resp, status, _ = self.engine.dispatch(
                proxy_name=self.proxy_name,
                raw_body=raw,
                content_type="text/plain",
                accept_type="application/json",
                transport="Mail",
                headers={"X-API-Key": self.api_key},
            )
            results.append((resp, status))
        return results


class JMSTransport:
    """In-memory JMS queue adapter forwarding messages to MediationEngine."""

    def __init__(self, engine: MediationEngine, queue_name: str, proxy_name: str, api_key: str) -> None:
        self.engine = engine
        self.queue_name = queue_name
        self.proxy_name = proxy_name
        self.api_key = api_key
        self.queue: Queue[bytes] = Queue()

    def enqueue(self, payload: dict[str, Any]) -> None:
        self.queue.put(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    def consume_all(self) -> list[tuple[bytes, int]]:
        results = []
        while not self.queue.empty():
            raw = self.queue.get()
            resp, status, _ = self.engine.dispatch(
                proxy_name=self.proxy_name,
                raw_body=raw,
                content_type="application/json",
                transport="JMS",
                headers={"X-API-Key": self.api_key, "X-JMS-Queue": self.queue_name},
            )
            results.append((resp, status))
        return results


class VFSTransport:
    """Real folder-based Virtual File System (VFS) drop-in transport."""

    def __init__(self, engine: MediationEngine, inbox_dir: Path, outbox_dir: Path, proxy_name: str, api_key: str) -> None:
        self.engine = engine
        self.inbox_dir = inbox_dir
        self.outbox_dir = outbox_dir
        self.proxy_name = proxy_name
        self.api_key = api_key
        self.inbox_dir.mkdir(parents=True, exist_ok=True)
        self.outbox_dir.mkdir(parents=True, exist_ok=True)

    def scan_once(self) -> int:
        processed = 0
        for file_path in sorted(self.inbox_dir.glob("*")):
            if not file_path.is_file():
                continue
            ctype = "application/xml" if file_path.suffix.lower() == ".xml" else "application/json"
            resp, _, _ = self.engine.dispatch(
                proxy_name=self.proxy_name,
                raw_body=file_path.read_bytes(),
                content_type=ctype,
                accept_type="application/json",
                transport="VFS",
                headers={"X-API-Key": self.api_key, "X-VFS-File": file_path.name},
            )
            (self.outbox_dir / f"{file_path.stem}.out.json").write_bytes(resp)
            file_path.unlink()
            processed += 1
        return processed


class FIXTransport:
    """Minimal FIX (Financial Information eXchange) tag=value transport adapter."""

    def __init__(self, engine: MediationEngine, proxy_name: str, api_key: str) -> None:
        self.engine = engine
        self.proxy_name = proxy_name
        self.api_key = api_key

    @staticmethod
    def parse_fix(fix_message: str) -> dict[str, str]:
        fields = {}
        for part in fix_message.strip().split("|"):
            if "=" in part:
                k, v = part.split("=", 1)
                fields[k.strip()] = v.strip()
        return fields

    def send_fix(self, fix_message: str) -> tuple[bytes, int]:
        parsed = self.parse_fix(fix_message)
        mapped = {
            "order_id": parsed.get("11", "FIX-0"),
            "symbol": parsed.get("55", "UNKNOWN"),
            "qty": int(parsed.get("38", "1")),
            "side": "BUY" if parsed.get("54") == "1" else "SELL",
        }
        resp, status, _ = self.engine.dispatch(
            proxy_name=self.proxy_name,
            raw_body=json.dumps(mapped).encode("utf-8"),
            content_type="application/json",
            transport="FIX",
            headers={"X-API-Key": self.api_key},
        )
        return resp, status
