"""Persistence, documentation audit, and JMX-style monitoring layer."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from message import MessageContext


class MessageDatabase:
    """SQLite storage for mediated message audit logs (Data Base box)."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._lock = threading.Lock()
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS message_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT,
                timestamp REAL,
                transport TEXT,
                proxy_name TEXT,
                content_type TEXT,
                status_code INTEGER,
                fault TEXT,
                payload_json TEXT,
                trace_json TEXT
            )
            """
        )
        self.conn.commit()

    def record(self, ctx: MessageContext) -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO message_log
                (message_id, timestamp, transport, proxy_name, content_type, status_code, fault, payload_json, trace_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ctx.message_id,
                    ctx.timestamp,
                    ctx.transport,
                    ctx.proxy_name,
                    ctx.content_type,
                    ctx.status_code,
                    ctx.fault,
                    json.dumps(ctx.payload, ensure_ascii=False, default=str),
                    json.dumps(ctx.trace, ensure_ascii=False),
                ),
            )
            self.conn.commit()

    def recent(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT message_id, timestamp, transport, proxy_name, content_type, status_code, fault
                FROM message_log ORDER BY id DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [
            {
                "message_id": r[0],
                "timestamp": r[1],
                "transport": r[2],
                "proxy_name": r[3],
                "content_type": r[4],
                "status_code": r[5],
                "fault": r[6],
            }
            for r in rows
        ]

    def close(self) -> None:
        self.conn.close()


class JMXMonitor:
    """Exposes MBean-like runtime metrics (JMX box)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.start_time = time.time()
        self.total_messages = 0
        self.success_count = 0
        self.fault_count = 0
        self.throttled_count = 0
        self.unauthorized_count = 0
        self.by_transport: dict[str, int] = {}
        self.by_proxy: dict[str, int] = {}

    def record(self, ctx: MessageContext) -> None:
        with self._lock:
            self.total_messages += 1
            if ctx.status_code == 401:
                self.unauthorized_count += 1
                self.fault_count += 1
            elif ctx.status_code == 429:
                self.throttled_count += 1
                self.fault_count += 1
            elif ctx.fault:
                self.fault_count += 1
            else:
                self.success_count += 1
            self.by_transport[ctx.transport] = self.by_transport.get(ctx.transport, 0) + 1
            self.by_proxy[ctx.proxy_name] = self.by_proxy.get(ctx.proxy_name, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "mbean": "org.apache.synapse:type=MediationEngine",
                "uptime_seconds": round(time.time() - self.start_time, 2),
                "total_messages": self.total_messages,
                "success_count": self.success_count,
                "fault_count": self.fault_count,
                "throttled_count": self.throttled_count,
                "unauthorized_count": self.unauthorized_count,
                "by_transport": dict(self.by_transport),
                "by_proxy": dict(self.by_proxy),
            }


def generate_service_doc(proxies: dict[str, Any], endpoints: dict[str, Any]) -> dict[str, Any]:
    """Produces a lightweight DOC descriptor for deployed services (DOC box)."""
    return {
        "title": "Mini Apache Synapse ESB Service Catalog",
        "proxies": [
            {
                "name": name,
                "sequence": proxy.sequence_name,
                "endpoint": proxy.endpoint_name,
                "transports": proxy.transports,
            }
            for name, proxy in proxies.items()
        ],
        "endpoints": list(endpoints.keys()),
    }
