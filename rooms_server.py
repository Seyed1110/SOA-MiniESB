from mcp_stdio import serve, schema

rooms = {"A": {"seats": 2, "feature": "quiet", "slots": {"10:00", "14:00"}},
         "B": {"seats": 6, "feature": "projector", "slots": {"14:00"}},
         "C": {"seats": 1, "feature": "quiet", "slots": {"09:00"}}}
bookings = {}


def available(slot, size):
    """List rooms with enough seats at the given time."""
    return {"rooms": [{"room": k, "feature": v["feature"], "seats": v["seats"]}
                      for k, v in rooms.items() if slot in v["slots"] and v["seats"] >= size]}


def reserve(slot, room, size):
    """Check availability again and claim the room for one hour."""
    if room not in [r["room"] for r in available(slot, size)["rooms"]]:
        return {"status": "conflict"}
    rooms[room]["slots"].remove(slot)
    ref = f"{room}-{slot.replace(':', '')}"
    bookings[ref] = (room, slot)
    return {"status": "reserved", "reference": ref, "room": room, "slot": slot}


def cancel(reference):
    """Release a booking after a calendar conflict."""
    if reference not in bookings:
        return {"status": "unknown"}
    room, slot = bookings.pop(reference)
    rooms[room]["slots"].add(slot)
    return {"status": "released"}


if __name__ == "__main__":
    serve("rooms", {"available": (available, schema(slot=str, size=int)),
                    "reserve": (reserve, schema(slot=str, room=str, size=int)),
                    "cancel": (cancel, schema(reference=str))})
