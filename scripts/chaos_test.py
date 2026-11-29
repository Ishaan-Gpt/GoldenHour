"""Proof under failure: kill -9 the pipeline's stages in the middle of a crash wave.

Starts its own copy of the four back-end stages on a fresh topic prefix, fires a scripted
wave of real crashes and harmless events, SIGKILLs the verifier, the dispatcher and the
detector while incidents are in flight, restarts each one, then reads every topic back and
checks that:
  * every real crash got exactly one ambulance (none lost, none doubled)
  * no harmless event got an ambulance
Usage: KAFKA_BOOTSTRAP_SERVERS=... python scripts/chaos_test.py   (exit code 0 = pass)
"""
from __future__ import annotations

import collections
import json
import os
import signal
import subprocess
import sys
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["TOPIC_PREFIX"] = os.environ.get("CHAOS_PREFIX", f"chaos{uuid.uuid4().hex[:5]}_")

from common.kafka_io import make_producer, read_log, topic  # noqa: E402

LOGDIR = os.path.join(ROOT, "logs", "chaos")
os.makedirs(LOGDIR, exist_ok=True)
procs: dict[str, subprocess.Popen] = {}
timeline: list[str] = []
T0 = time.time()


def say(msg: str) -> None:
    line = f"[t+{time.time() - T0:5.1f}s] {msg}"
    timeline.append(line)
    print(line, flush=True)


def start(mode: str) -> None:
    env = dict(os.environ, MODE=mode, SIM_AUTO="false", SIM_SEED="11", SIM_AMBULANCE_TIME_SCALE="20")
    log = open(os.path.join(LOGDIR, f"{mode}.log"), "a")
    procs[mode] = subprocess.Popen([sys.executable, "-u", "main.py"], cwd=ROOT, env=env, stdout=log, stderr=log)
    say(f"started {mode} (pid {procs[mode].pid})")


def kill(mode: str) -> None:
    p = procs[mode]
    os.kill(p.pid, signal.SIGKILL)
    p.wait()
    say(f"KILLED {mode} with SIGKILL (pid {p.pid}), no clean shutdown")


def main() -> int:
    subprocess.run([sys.executable, "scripts/create_topics.py"], cwd=ROOT, check=True, capture_output=True)
    say(f"topics created with prefix {os.environ['TOPIC_PREFIX']}")
    for m in ("dispatcher", "verifier", "detector", "simulator"):
        start(m)
    time.sleep(14)  # consumer groups join
    prod = make_producer()

    def fire(kind: str) -> None:
        prod.send(topic("sim_commands"), key="cmd",
                  value={"event_id": f"cmd:{uuid.uuid4().hex}", "cmd": "trigger", "kind": kind, "ts": time.time()})
        prod.flush()

    wave = ["crash", "pothole", "slide", "speed_breaker", "crash_silent", "parked_drop", "crash", "pothole",
            "fall_ok", "crash", "speed_breaker", "slide", "pothole", "crash", "parked_drop", "crash_silent",
            "pothole", "crash", "speed_breaker", "slide"]
    chaos = {3: ("kill", "verifier"), 7: ("start", "verifier"),
             9: ("kill", "dispatcher"), 13: ("start", "dispatcher"),
             15: ("kill", "detector"), 17: ("start", "detector")}
    for i, kind in enumerate(wave):
        fire(kind)
        say(f"fired {kind}")
        if i in chaos:
            action, mode = chaos[i]
            kill(mode) if action == "kill" else start(mode)
        time.sleep(3)
    say("wave done; letting the pipeline settle for 75 s")
    time.sleep(75)

    truths = read_log("sim_truth", 15)
    incidents = read_log("incidents", 15)
    orders = read_log("dispatch_orders", 15)
    for p in procs.values():
        p.send_signal(signal.SIGTERM)
    for p in procs.values():
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()

    orders_per_incident = collections.Counter(o["incident_id"] for o in orders)
    final: dict[str, dict] = {}
    for e in incidents:
        if e["status"] != "SUSPECTED":
            final.setdefault(e["incident_id"], e)
    by_rider = collections.defaultdict(list)
    for e in final.values():
        by_rider[e["rider_id"]].append(e)
    rows = []
    for tr in truths:
        inc = None
        for e in by_rider[tr["rider_id"]]:
            impacts = e["candidate"].get("impacts", [e["impact_ts"]])
            if any(tr["ts"] - 1 <= x <= tr["ts"] + 6 for x in impacts):
                inc = e
        n = orders_per_incident.get(inc["incident_id"], 0) if inc else 0
        lat = next((o["impact_to_dispatch_s"] for o in orders if inc and o["incident_id"] == inc["incident_id"]), None)
        rows.append({"kind": tr["kind"], "rider": tr["rider_id"], "needs_help": tr["needs_help"],
                     "status": inc["status"] if inc else "NOT_FLAGGED", "ambulances_sent": n,
                     "impact_to_dispatch_s": lat, "reason": inc["reason"] if inc else ""})
    real = [r for r in rows if r["needs_help"]]
    benign = [r for r in rows if not r["needs_help"]]
    lost = [r for r in real if r["ambulances_sent"] == 0]
    doubled = [r for r in rows if r["ambulances_sent"] > 1]
    false_sent = [r for r in benign if r["ambulances_sent"] > 0]
    dup_orders = sum(n - 1 for n in orders_per_incident.values() if n > 1)
    result = {
        "kills": sum(1 for a, _ in chaos.values() if a == "kill"),
        "events_fired": len(truths),
        "real_crashes": len(real),
        "real_crashes_with_exactly_one_ambulance": sum(r["ambulances_sent"] == 1 for r in real),
        "lost": len(lost), "double_dispatches": len(doubled), "duplicate_order_messages": dup_orders,
        "harmless_events": len(benign), "harmless_with_ambulance": len(false_sent),
        "impact_to_dispatch_s": sorted(r["impact_to_dispatch_s"] for r in real if r["impact_to_dispatch_s"] is not None),
        "rows": rows, "timeline": timeline,
    }
    out = os.path.join(ROOT, "bench", "chaos_result.json")
    with open(out, "w") as f:
        json.dump(result, f, indent=2)
    ok = not lost and not doubled and not false_sent and len(real) > 0
    print(json.dumps({k: v for k, v in result.items() if k not in ("rows", "timeline")}, indent=2))
    print("PASS" if ok else "FAIL", "->", out)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
