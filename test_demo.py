import io
import json
import unittest
from unittest.mock import patch
from agents import Planner, Librarian
from bus import MiniESB, transform
from main import run


class DemoTests(unittest.TestCase):
    def test_rename_duplicates_and_conflicts(self):
        message = {"event": "sync", "participants": 5, "room": "Lab"}
        self.assertEqual(transform(message), {"event": "sync", "size": 5, "room": "Lab"})
        self.assertEqual(message["participants"], 5)
        self.assertNotIn("size", message)
        self.assertEqual(transform({"participants": 2, "size": 2}), {"size": 2})
        original = {"action": "list"}
        self.assertEqual(transform(original), original)
        self.assertIsNot(transform(original), original)
        with self.assertRaises(ValueError):
            transform({"participants": 2, "size": 3})

    def test_room_message_validation(self):
        with MiniESB() as bus, patch.object(bus.endpoints["rooms"], "call") as call:
            for payload in ({"participants": 2, "size": 3}, {"size": 0},
                            {"participants": True, "size": 1}, {"participants": -1},
                            {"size": "2"}, {"participants": 2, "size": 2.0}):
                with self.subTest(payload=payload), self.assertRaises(RuntimeError):
                    bus.send("librarian", "room.find", slot="10:00", **payload)
            call.assert_not_called()

    def test_negotiation(self):
        data = run("Earliest quiet room")
        self.assertEqual(data["trace"][0]["reply"]["slots"], ["09:00", "10:00", "14:00"])
        self.assertEqual(data["trace"][3]["status"], "reject")
        self.assertEqual(data["result"]["reference"], "A-1000")
        self.assertEqual(data["trace"][-1]["reply"]["status"], "recorded")

    def test_projector(self):
        self.assertEqual(run("زودترین زمان برای ارائه با پروژکتور")["result"]["reference"], "B-1400")

    def test_late(self):
        self.assertEqual(run("آخرین ساعت برای مطالعه در سکوت")["result"]["reference"], "A-1400")

    def test_discovery_and_filter(self):
        with MiniESB() as bus:
            self.assertEqual(bus.endpoints["calendar"].tools, {"common_slots", "add_event"})
            self.assertEqual(bus.endpoints["rooms"].tools, {"available", "reserve", "cancel"})
            self.assertEqual(bus.send("librarian", "room.find", slot="09:00", participants=2)["rooms"], [])
            self.assertEqual(bus.trace[-1]["arguments"], {"slot": "09:00", "size": 2})
            with self.assertRaises(PermissionError):
                bus.send("planner", "room.find", slot="10:00", participants=2)
            with self.assertRaises(ValueError):
                bus.send("planner", "unknown")
            with self.assertRaises(RuntimeError):
                bus.send("librarian", "room.find", slot="10:00", participants=0)
            self.assertIn("fault", bus.trace[-1])

    def test_double_booking_and_release(self):
        with MiniESB() as bus:
            args = dict(room="A", slot="10:00", participants=2)
            first = bus.send("librarian", "room.book", **args)
            self.assertEqual(bus.send("librarian", "room.book", **args)["status"], "conflict")
            bus.send("librarian", "room.undo", reference=first["reference"])
            self.assertEqual(bus.send("librarian", "room.book", **args)["status"], "reserved")

    def test_calendar_conflict_compensates(self):
        with MiniESB() as bus:
            partner = Librarian(bus, "local")
            original = partner.reply

            def concurrent_booking(proposal):
                result = original(proposal)
                if proposal["slot"] == "10:00":
                    bus.send("planner", "calendar.add", slot="10:00", reference="other")
                return result

            partner.reply = concurrent_booking
            out = Planner(bus, "local").run("early quiet", partner)
            self.assertEqual(out["reference"], "A-1400")
            self.assertTrue(any(x.get("action") == "room.undo" for x in bus.trace))
            self.assertTrue(bus.send("librarian", "room.find", slot="10:00", participants=2)["rooms"])

    def test_no_match(self):
        with MiniESB() as bus:
            bus.send("librarian", "room.book", slot="14:00", room="B", participants=2)
            out = Planner(bus, "local").run("projector", Librarian(bus, "local"))
            self.assertEqual(out["status"], "no_match")

    def test_llm_adapter_with_stub(self):
        def fake_api(req, timeout):
            messages = json.loads(req.data)["messages"]
            options = json.loads(messages[1]["content"])["allowed"]
            return io.BytesIO(json.dumps({"choices": [{"message": {"content": options[0]}}]}).encode())
        with patch.dict("os.environ", OPENROUTER_API_KEY="test", OPENROUTER_MODEL="test"), \
             patch("agents.urlopen", side_effect=fake_api) as api:
            self.assertEqual(run("early quiet", "llm")["result"]["reference"], "A-1000")
            self.assertEqual(api.call_count, 4)

    def test_invalid_model_output(self):
        with patch("builtins.input", return_value="19:00"):
            with self.assertRaises(ValueError):
                run("quiet", "manual")


if __name__ == "__main__":
    unittest.main()
