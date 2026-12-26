"""Two decision policies. The local model learns each intent from examples."""
import json
import math
import os
import re
from collections import Counter
from urllib.request import Request, urlopen

TIME = {
    "early": "early earliest morning soon first before lunch | زود صبح زودترین اولین اول وقت هرچه زودتر",
    "late": "late latest afternoon evening last after lunch | دیر آخرین عصر بعد از ظهر دیرترین بعدازظهر"}
ROOM = {
    "quiet": "quiet silent silence reading study calm concentration | ساکت سکوت آرام مطالعه تمرکز بی صدا",
    "projector": "projector screen slides presentation present video | پروژکتور ویدئوپروژکتور نمایش اسلاید ارائه تصویر"}


def tokens(text):
    return re.findall(r"\w+", text.lower().replace("ي", "ی").replace("ك", "ک"))


def classify(text, examples):
    # Multinomial naive Bayes with equal priors and Laplace smoothing.
    counts = {label: Counter(tokens(data)) for label, data in examples.items()}
    vocabulary = set().union(*counts.values())
    words = [w for w in tokens(text) if w in vocabulary]
    if not words:
        return next(iter(examples))

    def score(label):
        freq = counts[label]
        denominator = sum(freq.values()) + len(vocabulary)
        return sum(math.log((freq[w]+1)/denominator) for w in words)
    return max(counts, key=score)


def choose(role, task, options, mode, local_choice):
    if mode == "local":
        return local_choice
    if mode == "manual":
        print(role, task, options)
        picked = input("Selected option: ").strip()
    else:
        key, model = os.environ.get("OPENROUTER_API_KEY"), os.environ.get("OPENROUTER_MODEL")
        if not key or not model:
            raise ValueError("Set OPENROUTER_API_KEY and OPENROUTER_MODEL first")
        messages = [{"role": "system", "content": f"You are the {role} agent. "
                     "Choose exactly one allowed option. Return just the option, no quotes."},
                    {"role": "user", "content": json.dumps({"task": task, "allowed": options},
                                                          ensure_ascii=False)}]
        payload = json.dumps({"model": model, "messages": messages, "temperature": 0}).encode()
        req = Request("https://openrouter.ai/api/v1/chat/completions", data=payload,
                      headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"})
        with urlopen(req, timeout=40) as response:
            picked = json.load(response)["choices"][0]["message"]["content"].strip()
    if picked not in options:
        raise ValueError(f"Invalid {role} response. Allowed values: {options}")
    return picked


class Librarian:
    def __init__(self, bus, mode):
        self.bus, self.mode = bus, mode

    def reply(self, proposal):
        slot = proposal["slot"]
        query = {"slot": slot, "participants": 2}
        rooms = self.bus.send("librarian", "room.find", **query)["rooms"]
        preference = proposal["request"]
        desired = classify(preference, ROOM)
        default = next((r["room"] for r in rooms if r["feature"] == desired), "reject")
        choice = choose("librarian", {"request": preference, "slot": slot, "rooms": rooms,
                        "rule": "Require requested equipment or quiet. Ignore time ranking. "
                                "Default quiet. Reject if unavailable."},
                        [r["room"] for r in rooms] + ["reject"], self.mode, default)
        result = {"status": "reject", "slot": slot}
        if choice != "reject":
            result = self.bus.send("librarian", "room.book", room=choice, **query)
        return self.bus.message("librarian", "planner", **result)

    def rollback(self, message):
        return self.bus.send("librarian", "room.undo", reference=message["reference"])


class Planner:
    def __init__(self, bus, mode):
        self.bus, self.mode = bus, mode

    def run(self, request, partner):
        remaining = self.bus.send("planner", "calendar.free")["slots"].copy()
        rejected = []
        while remaining:
            default = max(remaining) if classify(request, TIME) == "late" else min(remaining)
            slot = choose("planner", {"request": request, "rejected": rejected,
                          "rule": "Select by time preference only. Default earliest."},
                          remaining, self.mode, default)
            remaining.remove(slot)
            proposal = self.bus.message("planner", "librarian", slot=slot, request=request)
            answer = partner.reply(proposal)
            if answer["status"] != "reserved":
                rejected.append(slot)
                continue
            ref = answer["reference"]
            event = self.bus.send("planner", "calendar.add", slot=slot, reference=ref)
            if event["status"] == "recorded":
                return dict(answer, status="confirmed")
            undo = self.bus.message("planner", "librarian", action="undo", reference=ref)
            if partner.rollback(undo)["status"] != "released":
                raise RuntimeError("Rollback failed for " + ref)
            rejected.append(slot)
        return {"status": "no_match"}
