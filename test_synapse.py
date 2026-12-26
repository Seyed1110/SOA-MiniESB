"""Automated verification tests for the Synapse demo."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from builders_formatters import MessageBuilder, MessageFormatter
from demo import API_KEY, build_demo_engine
from transports import FIXTransport, JMSTransport, MailTransport, VFSTransport


class TestMiniSynapse(unittest.TestCase):
    def test_builders_and_formatters_roundtrip(self) -> None:
        sample = {"order_id": "1", "item": "Book"}
        for ctype in ("application/json", "application/hessian", "application/xml", "application/soap+xml"):
            raw = MessageFormatter.format(sample, ctype)
            parsed = MessageBuilder.build(raw, ctype)
            self.assertIsInstance(parsed, dict)
            self.assertTrue(len(parsed) > 0)

    def test_pipeline_qos_and_transports(self) -> None:
        engine, logs, events = build_demo_engine(":memory:")
        try:
            # Unauthorized rejected
            _, status, _ = engine.dispatch("OrderProxy", b'{"a":1}', headers={"X-API-Key": "bad"})
            self.assertEqual(status, 401)

            # First valid call = MISS, second = HIT
            _, s1, c1 = engine.dispatch("OrderProxy", b'{"order_id":"1"}', headers={"X-API-Key": API_KEY})
            _, s2, c2 = engine.dispatch("OrderProxy", b'{"order_id":"1"}', headers={"X-API-Key": API_KEY})
            self.assertEqual((s1, s2), (200, 200))
            self.assertIn("QoS:Cache(MISS)", c1.trace)
            self.assertIn("QoS:Cache(HIT)", c2.trace)
            self.assertEqual(len(events), 1)
            self.assertTrue(len(logs) >= 2)

            # Mail, JMS, VFS, FIX
            mail = MailTransport(engine, "NotifyProxy", API_KEY)
            mail.receive_email("Hi", "Body")
            self.assertEqual(mail.poll_once()[0][1], 200)

            jms = JMSTransport(engine, "q", "OrderProxy", API_KEY)
            jms.enqueue({"order_id": "jms1"})
            self.assertEqual(jms.consume_all()[0][1], 200)

            with tempfile.TemporaryDirectory() as td:
                in_d, out_d = Path(td) / "in", Path(td) / "out"
                in_d.mkdir()
                (in_d / "a.xml").write_text("<Order><id>9</id></Order>", encoding="utf-8")
                vfs = VFSTransport(engine, in_d, out_d, "OrderProxy", API_KEY)
                self.assertEqual(vfs.scan_once(), 1)
                self.assertTrue((out_d / "a.out.json").exists())

            fix = FIXTransport(engine, "OrderProxy", API_KEY)
            _, fstatus = fix.send_fix("8=FIX.4.2|11=F1|55=ABC|38=2|54=1")
            self.assertEqual(fstatus, 200)

            snap = engine.jmx.snapshot()
            self.assertEqual(snap["unauthorized_count"], 1)
            self.assertGreaterEqual(snap["success_count"], 6)
        finally:
            engine.db.close()
