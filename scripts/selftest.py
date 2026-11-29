"""Run the live pipeline self-test against a deployed control room and print the trace.

Needs no Kafka credentials: the control room (running inside Condense) fires a real crash and
a real pothole through the pipeline and reports which app handled each hop.
Usage: python scripts/selftest.py https://<your-control-room-url>
"""
import json
import sys
import time
import urllib.request


def call(url, method="GET"):
    req = urllib.request.Request(url, method=method, data=b"{}" if method == "POST" else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read())


def main(base: str) -> int:
    base = base.rstrip("/")
    h = call(f"{base}/api/health")
    print(f"Topic prefix: {h['topic_prefix'] or '(none)'}")
    for s in h["streams"]:
        print(f"  {'OK ' if s['ok'] else 'XX '} {s['topic']:<40} {s['detail']}  [{s['app']}]")
    tid = call(f"{base}/api/selftest", "POST")["id"]
    print(f"\nSelf-test {tid}: firing a crash and a pothole through the live pipeline…")
    while True:
        r = call(f"{base}/api/selftest?id={tid}")
        if r["status"] != "RUNNING":
            break
        time.sleep(3)
    for c in r["cases"]:
        print(f"\n{c['kind'].upper()}: {'PASS' if c['ok'] else 'FAIL'}")
        for s in c["steps"]:
            at = f"+{s['after_s']:>4} s" if s["after_s"] is not None else "   –   "
            print(f"  {'OK ' if s['ok'] else 'XX '} {at}  {s['step']:<48} {s['app']:<14} {s['detail'] or ''}")
    print(f"\nRESULT: {r['status']} in {r['elapsed_s']} s")
    if r["status"] != "PASS":
        print("The first XX line names the Condense app to open: check its logs and its env variables.")
    return 0 if r["status"] == "PASS" else 1


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
