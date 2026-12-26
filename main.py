import argparse
import json
import sys
from agents import Planner, Librarian
from bus import MiniESB


def run(request, mode="local"):
    with MiniESB() as bus:
        result = Planner(bus, mode).run(request, Librarian(bus, mode))
        return {"mode": mode, "request": request, "trace": bus.trace, "result": result}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Find a study room for a pair of students.")
    parser.add_argument("request", nargs="?", default="Earliest quiet room for study")
    parser.add_argument("--mode", choices=["local", "llm", "manual"], default="local")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    print(json.dumps(run(args.request, args.mode), ensure_ascii=False, indent=2))
