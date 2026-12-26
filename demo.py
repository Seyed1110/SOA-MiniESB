"""Runnable demonstration of the simplified Apache Synapse ESB architecture."""

from __future__ import annotations

import json
import tempfile
import urllib.request
from pathlib import Path

from builders_formatters import MessageFormatter
from engine import (
    Endpoint,
    EnrichMediator,
    EventSource,
    FilterMediator,
    LogMediator,
    MediationEngine,
    ProxyService,
    ScheduledTask,
    Sequence,
    TransformMediator,
)
from qos import QoSManager
from storage import JMXMonitor, MessageDatabase
from transports import (
    FIXTransport,
    HTTPTransport,
    JMSTransport,
    MailTransport,
    VFSTransport,
)

API_KEY = "local-demo-key"


def build_demo_engine(db_path: Path | str = ":memory:") -> tuple[MediationEngine, list[str], list[str]]:
    logs: list[str] = []
    events: list[str] = []

    qos = QoSManager(valid_keys={API_KEY}, cache_ttl=30, rate_limit=50, rate_window=10)
    db = MessageDatabase(db_path)
    jmx = JMXMonitor()
    engine = MediationEngine(qos=qos, db=db, jmx=jmx)

    # EventSource (Pub/Sub)
    order_events = EventSource("OrderEvents")
    order_events.subscribe(lambda ctx: events.append(f"AuditSubscriber received {ctx.message_id[:8]}"))
    engine.register_event_source(order_events)

    # Backend Endpoints
    def order_backend(ctx):
        order_events.publish(ctx)
        return {
            "status": "ACCEPTED",
            "esb_node": "synapse-mini-1",
            "order": ctx.payload,
        }

    def notify_backend(ctx):
        return {"delivered": True, "summary": ctx.payload}

    engine.register_endpoint(Endpoint("OrderBackend", order_backend))
    engine.register_endpoint(Endpoint("NotifyBackend", notify_backend))

    # Sequences (pipelines of Mediators)
    order_in_seq = Sequence(
        "OrderInSequence",
        [
            LogMediator("IN", sink=logs),
            FilterMediator(lambda c: isinstance(c.payload, dict) and bool(c.payload), "Empty payload"),
            EnrichMediator({"source": "synapse-mini", "currency": "IRR"}),
            TransformMediator(lambda p: {**p, "normalized": True}, label="normalize-order"),
        ],
    )
    order_out_seq = Sequence(
        "OrderOutSequence",
        [
            LogMediator("OUT", sink=logs),
        ],
    )
    notify_seq = Sequence("NotifySequence", [LogMediator("NOTIFY", sink=logs)])

    engine.register_sequence(order_in_seq)
    engine.register_sequence(order_out_seq)
    engine.register_sequence(notify_seq)

    # Proxy Services
    engine.register_proxy(
        ProxyService(
            name="OrderProxy",
            sequence_name="OrderInSequence",
            out_sequence_name="OrderOutSequence",
            endpoint_name="OrderBackend",
            transports=["HTTP", "JMS", "VFS", "FIX"],
        )
    )
    engine.register_proxy(
        ProxyService(
            name="NotifyProxy",
            sequence_name="NotifySequence",
            endpoint_name="NotifyBackend",
            transports=["Mail"],
            use_cache=False,
        )
    )

    # Scheduled Task
    engine.register_task(ScheduledTask("Heartbeat", interval_seconds=5.0, action=lambda: logs.append("[TASK] heartbeat")))

    return engine, logs, events


def main() -> None:
    db_file = ":memory:"
    engine, logs, events = build_demo_engine(db_file)
    http = HTTPTransport(engine, host="127.0.0.1", port=0)
    http.start()
    base = f"http://127.0.0.1:{http.port}"

    try:
        print("=== Mini Apache Synapse ESB Demo ===")
        print(f"HTTP Transport listening on {base}")

        # 1) HTTP + JSON
        payload = json.dumps({"order_id": "ORD-101", "item": "Clean Code", "qty": 2}).encode("utf-8")
        req = urllib.request.Request(
            f"{base}/services/OrderProxy",
            data=payload,
            headers={"Content-Type": "application/json", "X-API-Key": API_KEY},
            method="POST",
        )
        with urllib.request.urlopen(req) as resp:
            print("\n[1] HTTP JSON Response:", resp.status, resp.read().decode("utf-8"))

        # 2) HTTP + SOAP -> JSON transformation via Builders & Formatters
        soap_body = (
            b'<?xml version="1.0"?>'
            b'<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope">'
            b"<soap:Body><Order><order_id>ORD-102</order_id><item>Design Patterns</item><qty>1</qty></Order></soap:Body>"
            b"</soap:Envelope>"
        )
        req_soap = urllib.request.Request(
            f"{base}/services/OrderProxy",
            data=soap_body,
            headers={
                "Content-Type": "application/soap+xml",
                "Accept": "application/json",
                "X-API-Key": API_KEY,
            },
            method="POST",
        )
        with urllib.request.urlopen(req_soap) as resp:
            print("[2] HTTP SOAP->JSON Response:", resp.status, resp.read().decode("utf-8"))

        # 3) QoS Security rejection (wrong key)
        req_bad = urllib.request.Request(
            f"{base}/services/OrderProxy",
            data=payload,
            headers={"Content-Type": "application/json", "X-API-Key": "WRONG"},
            method="POST",
        )
        try:
            urllib.request.urlopen(req_bad)
        except urllib.error.HTTPError as err:
            print("[3] QoS Security Rejection:", err.code, err.read().decode("utf-8"))

        # 4) JMS Transport
        jms = JMSTransport(engine, "orders.q", "OrderProxy", API_KEY)
        jms.enqueue({"order_id": "ORD-103", "item": "SOA Architecture", "qty": 3})
        jms_out = jms.consume_all()
        print("[4] JMS Transport Response:", jms_out[0][1], jms_out[0][0].decode("utf-8"))

        # 5) Mail Transport (text/plain)
        mail = MailTransport(engine, "NotifyProxy", API_KEY)
        mail.receive_email("Order Shipped", "Order ORD-101 has left the warehouse.")
        mail_out = mail.poll_once()
        print("[5] Mail Transport Response:", mail_out[0][1], mail_out[0][0].decode("utf-8"))

        # 6) VFS Transport (POX XML file drop)
        with tempfile.TemporaryDirectory() as td:
            in_dir = Path(td) / "in"
            out_dir = Path(td) / "out"
            in_dir.mkdir()
            (in_dir / "order_vfs.xml").write_text(
                "<Order><order_id>ORD-104</order_id><item>ESB Guide</item><qty>1</qty></Order>",
                encoding="utf-8",
            )
            vfs = VFSTransport(engine, in_dir, out_dir, "OrderProxy", API_KEY)
            count = vfs.scan_once()
            vfs_text = (out_dir / "order_vfs.out.json").read_text(encoding="utf-8")
            print(f"[6] VFS Transport ({count} file):", vfs_text)

        # 7) FIX Transport
        fix = FIXTransport(engine, "OrderProxy", API_KEY)
        fix_resp, fix_status = fix.send_fix("8=FIX.4.2|35=D|11=FIX-77|55=UTBOOK|38=5|54=1")
        print("[7] FIX Transport Response:", fix_status, fix_resp.decode("utf-8"))

        # 8) Hessian binary framing check via direct dispatch
        hessian_bytes = MessageFormatter.format({"order_id": "ORD-105", "item": "HessianTest"}, "application/hessian")
        h_resp, h_status, _ = engine.dispatch(
            "OrderProxy",
            hessian_bytes,
            content_type="application/hessian",
            accept_type="application/json",
            transport="HTTP",
            headers={"X-API-Key": API_KEY},
        )
        print("[8] Hessian Binary Builder->JSON:", h_status, h_resp.decode("utf-8"))

        # 9) JMX Monitoring & DOC endpoints
        with urllib.request.urlopen(f"{base}/jmx") as resp:
            print("\n=== JMX Metrics Snapshot ===")
            print(resp.read().decode("utf-8"))
        with urllib.request.urlopen(f"{base}/doc") as resp:
            print("\n=== Service DOC Catalog ===")
            print(resp.read().decode("utf-8"))
        print(f"\nEvents dispatched: {len(events)} | Cache hits: {engine.qos.cache.hits} | DB audit rows: {len(engine.db.recent(20))}")
    finally:
        http.stop()
        engine.stop_all_tasks()
        engine.db.close()


if __name__ == "__main__":
    main()
