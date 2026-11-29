"""Offline benchmark: the same Sim, Detector, Verifier and Dispatcher code as the pipeline,
run in one process on simulated time (no Kafka), over many hours of a simulated city.

Scores the pipeline against the simulator's ground truth:
  recall      real crashes that got CONFIRMED and an ambulance
  false dispatches  ambulances sent to a pothole, speed breaker, parked bike or an OK rider
  impact->dispatch  seconds from the impact sample to the dispatch order

Usage: python bench/benchmark.py [hours] [seed]
"""
from __future__ import annotations

import json
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from golden.detector import Detector  # noqa: E402
from golden.dispatcher import Dispatcher  # noqa: E402
from golden.sim import Sim  # noqa: E402
from golden.verifier import Verifier  # noqa: E402


def run(hours: float = 2.0, seed: int = 7, scenario_every_s: float = 20.0) -> dict:
    sim = Sim(riders=24, seed=seed, scenario_every_s=scenario_every_s)
    det, ver, dis = Detector(), Verifier(), Dispatcher()
    t0 = 1_800_000_000.0
    truths: list[dict] = []
    incidents: dict[str, dict] = {}
    orders: dict[str, dict] = {}
    candidates = 0
    pending: list[tuple[str, dict]] = []
    for i in range(int(hours * 3600)):
        now = t0 + i
        outs = list(pending)
        pending = []
        outs += sim.step(now, 1.0)
        queue = list(outs)
        while queue:
            t, ev = queue.pop(0)[0::2] if len(queue[0]) == 3 else queue.pop(0)
            nxt: list[tuple[str, dict]] = []
            if t == "sim_truth":
                truths.append(ev)
            elif t == "rider_telemetry":
                c = det.on_telemetry(ev)
                if c:
                    candidates += 1
                    nxt.append(("impact_candidates", c))
                nxt += [("incidents", e) for e in ver.on_telemetry(ev, now)]
            elif t == "rider_responses":
                nxt += [("incidents", e) for e in ver.on_response(ev, now)]
            elif t == "impact_candidates":
                nxt += [("incidents", e) for e in ver.on_candidate(ev, now)]
            elif t == "incidents":
                incidents[ev["incident_id"]] = ev
                nxt += [(tt, e) for tt, _, e in dis.on_incident(ev, now)]
            elif t == "ambulance_status":
                nxt += [(tt, e) for tt, _, e in dis.on_ambulance(ev, now)]
            elif t == "hospital_status":
                dis.on_hospital(ev)
            elif t == "dispatch_orders":
                orders[ev["incident_id"]] = ev
                sim.on_dispatch(ev, now)
            queue.extend(nxt)
        for e in ver.on_tick(now):
            pending.append(("incidents", "", e))
        for tt, k, e in dis.on_tick(now):
            pending.append((tt, k, e))

    # match each truth to the incident the pipeline raised for it
    by_rider: dict[str, list[dict]] = {}
    for inc in incidents.values():
        by_rider.setdefault(inc["rider_id"], []).append(inc)
    # An incident can cover two back-to-back events on one rider (a pothole, then a crash
    # 4 s later). It is matched to every truth whose time is one of its impact times.
    inc_truths: dict[str, list[dict]] = {}
    truth_inc: list[dict | None] = []
    for tr in truths:
        hit = None
        for inc in by_rider.get(tr["rider_id"], []):
            impacts = inc["candidate"].get("impacts", [inc["impact_ts"]])
            if any(tr["ts"] - 1 <= t <= tr["ts"] + 6 for t in impacts):
                if hit is None or inc["status"] != "DISMISSED":
                    hit = inc
        truth_inc.append(hit)
        if hit:
            inc_truths.setdefault(hit["incident_id"], []).append(tr)
    matched = set(inc_truths)
    rows = []
    for tr, hit in zip(truths, truth_inc):
        order = orders.get(hit["incident_id"]) if hit else None
        justified = bool(hit) and any(t["needs_help"] for t in inc_truths.get(hit["incident_id"], []))
        rows.append({"kind": tr["kind"], "needs_help": tr["needs_help"],
                     "status": hit["status"] if hit else "NOT_FLAGGED",
                     "reason": hit["reason"] if hit else "",
                     "dispatched": order is not None,
                     "false_dispatch": order is not None and not justified,
                     "impact_to_dispatch_s": order["impact_to_dispatch_s"] if order else None,
                     "eta_scene_min": order["eta_scene_min"] if order else None})
    spontaneous = [i for i in incidents.values() if i["incident_id"] not in matched and i["status"] == "CONFIRMED"]
    real = [r for r in rows if r["needs_help"]]
    benign = [r for r in rows if not r["needs_help"]]
    lat = [r["impact_to_dispatch_s"] for r in real if r["impact_to_dispatch_s"] is not None]
    by_kind: dict[str, dict] = {}
    for r in rows:
        k = by_kind.setdefault(r["kind"], {"n": 0, "dispatched": 0, "flagged": 0})
        k["n"] += 1
        k["dispatched"] += int(r["dispatched"])
        k["flagged"] += int(r["status"] != "NOT_FLAGGED")
    return {
        "simulated_hours": hours,
        "telemetry_events": int(hours * 3600 * 24),
        "candidates": candidates,
        "scenarios": len(rows),
        "real_crashes": len(real),
        "real_crashes_dispatched": sum(r["dispatched"] for r in real),
        "benign_events": len(benign),
        "benign_dispatched": sum(r["false_dispatch"] for r in benign),
        "benign_sharing_incident_with_real_crash": sum(r["dispatched"] and not r["false_dispatch"] for r in benign),
        "spontaneous_false_alarms": len(spontaneous),
        "impact_to_dispatch_s_median": round(statistics.median(lat), 1) if lat else None,
        "impact_to_dispatch_s_p95": round(sorted(lat)[int(0.95 * (len(lat) - 1))], 1) if lat else None,
        "by_kind": by_kind,
        "misses": [r for r in real if not r["dispatched"]][:10],
        "false_dispatches": [r for r in benign if r["false_dispatch"]][:10],
    }


if __name__ == "__main__":
    hours = float(sys.argv[1]) if len(sys.argv) > 1 else 2.0
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else 7
    print(json.dumps(run(hours, seed), indent=2))
