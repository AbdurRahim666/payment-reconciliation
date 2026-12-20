"""Replay the gateway emitter against a running server and assert the end state.

usage: python scripts/smoke_test.py --url http://localhost:8000 --secret xxx
Used by CI (against a local server) and by you (against the deployed URL).
"""
import argparse
import json
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def get(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--secret", required=True)
    a = ap.parse_args()
    base = a.url.rstrip("/")

    events = ROOT / "data" / "webhook_events.jsonl"
    expected = len([l for l in events.read_text().splitlines() if l.strip()])
    out = subprocess.run([sys.executable, str(ROOT / "webhook_emitter.py"), "--url", base + "/webhooks/payments",
                          "--secret", a.secret, "--events", str(events)], capture_output=True, text=True)
    print(out.stdout.strip())
    assert "Still failing after retries: 0" in out.stdout, "emitter could not deliver everything"

    st = get(base + "/api/webhooks/stats")["stats"]
    print(st)
    assert st["events"] == expected, f"stored {st['events']} events, expected {expected} (dedupe broken?)"
    assert st["rejected"] >= 1, "the forged event should have been rejected"
    s = get(base + "/api/summary")
    assert s["orders"]["ties"] and s["bank"]["ties"], "tie-out failed"
    print("OK  events:", st["events"], " exceptions:", s["exception_count"], " ties: True")


if __name__ == "__main__":
    main()
