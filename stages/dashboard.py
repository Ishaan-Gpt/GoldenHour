"""Condense OUTPUT connector with Expose HTTP: the live control-room dashboard.

Consumes every Golden Hour topic and serves:
  GET  /             the dashboard (static/index.html)
  GET  /api/state    one JSON snapshot (the page polls it every second; polling survives
                     any HTTPS proxy in front of the app, where server-sent events may be buffered)
  POST /api/command  demo buttons -> sim_commands topic
  POST /api/respond  the rider's phone ("I'm OK" / "Send help") -> rider_responses topic
  GET  /health
Standard library only, plus the vendored Kafka client.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.kafka_io import decode, env, make_consumer, make_producer, topic, unprefix

log = logging.getLogger("dashboard")
STATIC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")

TOPICS = ["rider_telemetry", "impact_candidates", "incidents", "ambulance_status", "hospital_status",
          "dispatch_orders", "notifications", "rider_responses", "sim_truth", "sim_commands"]


class State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.riders: dict[str, dict] = {}
        self.ambulances: dict[str, dict] = {}
        self.hospitals: dict[str, dict] = {}
        self.incidents: dict[str, dict] = {}
        self.orders: dict[str, dict] = {}
        self.notes: deque = deque(maxlen=60)
        self.truths: deque = deque(maxlen=400)
        self.candidates: deque = deque(maxlen=300)
        self.truth_by_cmd: dict[str, dict] = {}
        self.last_seen: dict[str, float] = {}
        self.counts = {t: 0 for t in TOPICS}
        self.rate_window: deque = deque(maxlen=4000)   # (ts, topic)
        self.started = time.time()
        self.last_event = 0.0

    def apply(self, t: str, ev: dict) -> None:
        now = time.time()
        with self.lock:
            self.counts[t] = self.counts.get(t, 0) + 1
            self.last_seen[t] = now
            self.rate_window.append((now, t))
            self.last_event = now
            if t == "rider_telemetry":
                self.riders[ev["rider_id"]] = {k: ev.get(k) for k in
                                               ("rider_id", "rider_name", "lat", "lon", "speed_kmh", "tilt_deg", "ts")}
            elif t == "ambulance_status":
                self.ambulances[ev["ambulance_id"]] = ev
            elif t == "hospital_status":
                self.hospitals[ev["hospital_id"]] = ev
            elif t == "incidents":
                cur = self.incidents.get(ev["incident_id"])
                if cur is None or cur.get("status") == "SUSPECTED":
                    ev = dict(ev)
                    ev["seen_at"] = now
                    if cur:
                        ev["suspected_at"] = cur.get("seen_at")
                    self.incidents[ev["incident_id"]] = ev
                if len(self.incidents) > 150:
                    for k in sorted(self.incidents, key=lambda k: self.incidents[k]["seen_at"])[:30]:
                        self.incidents.pop(k, None)
            elif t == "dispatch_orders":
                self.orders[ev["incident_id"]] = ev
            elif t == "notifications":
                self.notes.appendleft(ev)
            elif t == "sim_truth":
                self.truths.append(ev)
                if ev.get("cmd_id"):
                    self.truth_by_cmd[ev["cmd_id"]] = dict(ev, seen_at=now)
            elif t == "impact_candidates":
                self.candidates.append(dict(ev, seen_at=now))

    def scoreboard(self) -> dict:
        by_rider: dict[str, list[dict]] = {}
        for inc in self.incidents.values():
            by_rider.setdefault(inc["rider_id"], []).append(inc)
        real = real_sent = benign = benign_filtered = benign_sent = pending = pending_real = 0
        lat = []
        now = time.time()
        for tr in self.truths:
            hit = None
            for inc in by_rider.get(tr["rider_id"], []):
                impacts = (inc.get("candidate") or {}).get("impacts", [inc["impact_ts"]])
                if any(tr["ts"] - 1 <= x <= tr["ts"] + 6 for x in impacts):
                    hit = inc
            sent = bool(hit) and hit["incident_id"] in self.orders
            if tr["needs_help"]:
                real += 1
                real_sent += sent
                if sent:
                    o = self.orders[hit["incident_id"]]
                    # Pipeline latency only: an order sent >5 s after the verifier's decision waited for a free
                    # unit (e.g. a backlog replayed after a late deploy), which is queueing, not detection speed.
                    decided = hit.get("decided_at")
                    if decided is None or o.get("ts", decided) - decided <= 5:
                        lat.append(o["impact_to_dispatch_s"])
                elif now - tr["ts"] < 40:
                    pending += 1
                    pending_real += 1
            else:
                benign += 1
                if hit and hit["status"] == "DISMISSED":
                    benign_filtered += 1
                elif sent:
                    benign_sent += 1
                elif now - tr["ts"] < 40:
                    pending += 1
        lat.sort()
        return {"real": real, "real_dispatched": real_sent, "benign": benign,
                "benign_filtered": benign_filtered, "benign_dispatched": benign_sent, "pending": pending,
                "pending_real": pending_real,
                "median_impact_to_dispatch_s": lat[len(lat) // 2] if lat else None}

    def snapshot(self) -> dict:
        now = time.time()
        with self.lock:
            rates = {t: 0 for t in TOPICS}
            for ts, t in self.rate_window:
                if now - ts <= 5:
                    rates[t] += 1
            incs = sorted(self.incidents.values(), key=lambda i: -i["seen_at"])[:25]
            return {
                "now": now,
                "uptime_s": round(now - self.started),
                "last_event_age_s": round(now - self.last_event, 1) if self.last_event else None,
                "riders": list(self.riders.values()),
                "ambulances": list(self.ambulances.values()),
                "hospitals": list(self.hospitals.values()),
                "incidents": [{k: v for k, v in i.items() if k != "candidate"} |
                              {"peak_g": (i.get("candidate") or {}).get("peak_g"),
                               "speed_before_kmh": (i.get("candidate") or {}).get("speed_before_kmh")}
                              for i in incs],
                "orders": self.orders and {k: self.orders[k] for k in [i["incident_id"] for i in incs] if k in self.orders},
                "notifications": list(self.notes)[:20],
                "counts": dict(self.counts),
                "rates_per_s": {t: round(n / 5, 1) for t, n in rates.items()},
                "scoreboard": self.scoreboard(),
                "topic_prefix": env("TOPIC_PREFIX", ""),
            }


STATE = State()
PRODUCER = {"p": None}

# Which Condense app owns each step, so a failed step names the block to look at.
APPS = {"simulator": "ghsimulator", "detector": "ghdetector", "verifier": "ghverifier",
        "dispatcher": "ghdispatcher", "dashboard": "ghcontrolroom"}
CONTINUOUS = {"rider_telemetry": 5, "ambulance_status": 5, "hospital_status": 12}


def health() -> dict:
    now = time.time()
    with STATE.lock:
        topics = {t: {"messages": STATE.counts.get(t, 0),
                      "last_seen_s_ago": round(now - STATE.last_seen[t], 1) if t in STATE.last_seen else None}
                  for t in TOPICS}
    streams = []
    for t, limit in CONTINUOUS.items():
        age = topics[t]["last_seen_s_ago"]
        streams.append({"topic": topic(t), "ok": age is not None and age <= limit,
                        "detail": "no messages yet" if age is None else f"last message {age} s ago",
                        "app": APPS["simulator"]})
    return {"ok": all(x["ok"] for x in streams), "streams": streams,
            "topics": {topic(t): v for t, v in topics.items()}, "topic_prefix": env("TOPIC_PREFIX", "")}


class SelfTest:
    """Fire a real crash and a real pothole through the live pipeline and trace each hop."""

    TIMEOUT_S = 50

    def __init__(self) -> None:
        self.id = uuid.uuid4().hex[:8]
        self.started = time.time()
        self.cases = []
        for kind in ("crash", "pothole"):
            cmd_id = f"selftest-{self.id}-{kind}"
            produce("sim_commands", "cmd", {"event_id": f"cmd:{cmd_id}", "cmd": "trigger", "kind": kind,
                                            "cmd_id": cmd_id, "ts": self.started})
            self.cases.append({"kind": kind, "cmd_id": cmd_id})

    def report(self) -> dict:
        now = time.time()
        out, all_ok, done = [], True, True
        for case in self.cases:
            steps = self._trace(case)
            ok = all(st["ok"] for st in steps)
            all_ok &= ok
            done &= ok
            out.append({"kind": case["kind"], "ok": ok, "steps": steps})
        timed_out = now - self.started > self.TIMEOUT_S
        status = "PASS" if all_ok else ("FAIL" if timed_out else "RUNNING")
        return {"id": self.id, "status": status, "elapsed_s": round(now - self.started, 1),
                "timeout_s": self.TIMEOUT_S, "cases": out}

    def _trace(self, case: dict) -> list[dict]:
        t0 = self.started
        steps: list[dict] = []

        def step(name, app, topic_name, ok, at=None, detail=""):
            steps.append({"step": name, "app": app, "topic": topic(topic_name), "ok": bool(ok),
                          "after_s": round(at - t0, 1) if ok and at else None, "detail": detail})

        step("Control room sent the command", APPS["dashboard"], "sim_commands", True, t0)
        with STATE.lock:
            truth = STATE.truth_by_cmd.get(case["cmd_id"])
            step("City simulator played it on a rider", APPS["simulator"], "sim_truth", truth,
                 truth and truth["seen_at"], truth and f"{truth['rider_name']} ({truth['rider_id']})")
            if not truth:
                return steps
            rid, ts = truth["rider_id"], truth["ts"]
            cand = next((c for c in STATE.candidates if c["rider_id"] == rid and ts - 1 <= c["ts"] <= ts + 6), None)
            step("Impact detector flagged the impact", APPS["detector"], "impact_candidates", cand,
                 cand and cand["seen_at"], cand and ", ".join(cand.get("triggers", [])))
            inc = None
            for i in STATE.incidents.values():
                impacts = (i.get("candidate") or {}).get("impacts", [i["impact_ts"]])
                if i["rider_id"] == rid and any(ts - 1 <= x <= ts + 6 for x in impacts):
                    inc = i
            step("Crash verifier opened an incident", APPS["verifier"], "incidents", inc,
                 inc and (inc.get("suspected_at") or inc["seen_at"]), inc and inc["incident_id"])
            want = "CONFIRMED" if case["kind"] == "crash" else "DISMISSED"
            decided = inc and inc["status"] == want
            step(f"Crash verifier decided: {want}", APPS["verifier"], "incidents", decided,
                 decided and inc["seen_at"], inc["reason"] if inc and inc["status"] != "SUSPECTED" else "still checking")
            order = inc and STATE.orders.get(inc["incident_id"])
            if case["kind"] == "crash":
                step("Dispatcher sent an ambulance", APPS["dispatcher"], "dispatch_orders", order,
                     order and order["ts"], order and f"{order['ambulance_id']} -> {order['hospital_name']}")
                kinds = {n["kind"] for n in STATE.notes if inc and n.get("incident_id") == inc["incident_id"]}
                need = {"AMBULANCE_DISPATCH", "FAMILY_SMS", "HOSPITAL_PREALERT"}
                step("Dispatcher messaged crew, hospital and family", APPS["dispatcher"], "notifications",
                     need <= kinds, order and order["ts"], ", ".join(sorted(kinds)) or "none yet")
                amb = order and STATE.ambulances.get(order["ambulance_id"])
                moving = amb and amb.get("incident_id") == order["incident_id"]
                step("Simulator is driving the ambulance", APPS["simulator"], "ambulance_status",
                     moving or (amb and amb.get("last_incident") == (order or {}).get("incident_id")),
                     amb and amb.get("ts"), amb and amb.get("state"))
            else:
                settled = decided and time.time() - inc["seen_at"] > 3
                step("Dispatcher sent nothing (correct)", APPS["dispatcher"], "dispatch_orders",
                     settled and not order, settled and inc["seen_at"],
                     "an ambulance was sent to a pothole!" if order else "")
        return steps


SELFTESTS: dict[str, SelfTest] = {}


def consume_forever() -> None:
    group = env("DASHBOARD_CONSUMER_GROUP", f"goldenhour_dashboard_{uuid.uuid4().hex[:6]}")
    while True:
        try:
            c = make_consumer(group, TOPICS, auto_offset_reset=env("DASHBOARD_OFFSET_RESET", "latest"),
                              enable_auto_commit=True)
            log.info("dashboard consuming %s", [topic(t) for t in TOPICS])
            while True:
                for tp, records in c.poll(timeout_ms=300).items():
                    t = unprefix(tp.topic)
                    for r in records:
                        ev = decode(r.value)
                        if ev:
                            STATE.apply(t, ev)
        except Exception as exc:
            log.warning("dashboard consumer reconnecting: %s", exc)
            time.sleep(2)


def produce(t: str, key: str, ev: dict) -> None:
    if PRODUCER["p"] is None:
        PRODUCER["p"] = make_producer()
    PRODUCER["p"].send(topic(t), key=key, value=ev)
    PRODUCER["p"].flush(timeout=5)


class Handler(BaseHTTPRequestHandler):
    server_version = "GoldenHour/1.0"

    def log_message(self, *args):  # keep the logs for the pipeline
        pass

    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path in ("/", "/index.html"):
            with open(os.path.join(STATIC, "index.html"), "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if path == "/api/state":
            return self._send(200, json.dumps(STATE.snapshot()).encode(), "application/json")
        if path == "/health":
            return self._send(200, b'{"ok":true}', "application/json")
        if path == "/api/world":
            from golden.world import PLACES, ROUTES
            world = {"routes": [[PLACES[p] for p in r] for r in ROUTES],
                     "riders": int(env("SIM_RIDERS", "24")), "ambulance_time_scale": float(env("SIM_AMBULANCE_TIME_SCALE", "10"))}
            return self._send(200, json.dumps(world).encode(), "application/json")
        if path == "/api/health":
            return self._send(200, json.dumps(health()).encode(), "application/json")
        if path == "/api/selftest":
            tid = (self.path.split("id=") + [""])[1]
            t = SELFTESTS.get(tid) or (list(SELFTESTS.values())[-1] if SELFTESTS else None)
            if not t:
                return self._send(404, b'{"error":"no self-test yet; POST /api/selftest"}', "application/json")
            return self._send(200, json.dumps(t.report()).encode(), "application/json")
        return self._send(404, b"not found", "text/plain")

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = decode(self.rfile.read(n)) or {}
        now = time.time()
        if self.path == "/api/command":
            kind = str(body.get("kind", "crash"))
            produce("sim_commands", "cmd", {"event_id": f"cmd:{uuid.uuid4().hex}", "cmd": "trigger", "kind": kind,
                                            "rider_id": body.get("rider_id"), "ts": now})
            return self._send(202, b'{"queued":true}', "application/json")
        if self.path == "/api/selftest":
            t = SelfTest()
            SELFTESTS[t.id] = t
            return self._send(202, json.dumps({"id": t.id}).encode(), "application/json")
        if self.path == "/api/respond":
            rid = str(body.get("rider_id", ""))
            resp = "help" if body.get("response") == "help" else "ok"
            produce("rider_responses", rid, {"event_id": f"resp:{uuid.uuid4().hex}", "rider_id": rid,
                                             "response": resp, "ts": now, "source": "dashboard rider phone"})
            return self._send(202, b'{"sent":true}', "application/json")
        return self._send(404, b"not found", "text/plain")


def main() -> None:
    threading.Thread(target=consume_forever, daemon=True).start()
    port = int(env("PORT", "8080"))
    log.info("dashboard on :%d", port)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
