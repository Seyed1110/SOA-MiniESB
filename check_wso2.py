"""Check a local WSO2 MI instance with its health API published on port 9201."""
from urllib.request import ProxyHandler, build_opener
import sys


def check():
    client = build_opener(ProxyHandler({}))
    ok = True
    for name in ("liveness", "healthz"):
        url = "http://localhost:9201/" + name
        try:
            with client.open(url, timeout=5) as result:
                print(name, result.status, result.read(1024).decode(errors="replace"))
                ok &= result.status == 200
        except OSError as error:
            ok = False
            print(name, str(error))
    return ok


if __name__ == "__main__":
    sys.exit(0 if check() else 1)
