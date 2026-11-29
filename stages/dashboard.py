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
        self.counts = {t: 0 for t in TOPICS}
        self.rate_window: deque = deque(maxlen=4000)   # (ts, topic)
        self.started = time.time()
        self.last_event = 0.0

    def apply(self, t: str, ev: dict) -> None:
        now = time.time()
        with self.lock:
            self.counts[t] = self.counts.get(t, 0) + 1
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
                    lat.append(self.orders[hit["incident_id"]]["impact_to_dispatch_s"])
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
