from mcp_stdio import serve, schema

# One fictional study day. Each meeting lasts one hour.
free = {"ali": {"09:00", "10:00", "11:00", "14:00"},
        "sara": {"09:00", "10:00", "13:00", "14:00"}}


def common_slots():
    """Find one-hour slots when both members of the study group are free."""
    return {"slots": sorted(set.intersection(*free.values()))}


def add_event(slot, reference):
    """Add a confirmed booking to both calendars if the slot is still free."""
    if slot not in common_slots()["slots"]:
        return {"status": "conflict"}
    for times in free.values():
        times.remove(slot)
    return {"status": "recorded", "slot": slot, "reference": reference}


if __name__ == "__main__":
    serve("calendar", {"common_slots": (common_slots, schema()),
                       "add_event": (add_event, schema(slot=str, reference=str))})
