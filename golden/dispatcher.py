"""Stage 3: dispatcher. Turns a CONFIRMED incident into help that is already moving.

For each confirmed incident it picks:
  * the free ambulance with the shortest estimated time to the scene
  * the nearest trauma centre that has a bed and the right level for the severity band
and emits one dispatch order plus the notifications (rider's family, hospital pre-alert,
ambulance crew). SUSPECTED incidents that look CRITICAL put the nearest crew on standby
a few seconds early.

Idempotent: dispatched incident ids are rebuilt from the `dispatch_orders` topic at start-up,
so a replayed CONFIRMED event never sends a second ambulance.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .geo import eta_min, road_km

AMBULANCE_KMH = 28.0       # assumed average city speed with siren (README: assumptions)
GOLDEN_HOUR_MIN = 60.0
STALE_RESERVATION_S = 15.0
RIDER_COVER_S = 15 * 60    # queued incidents older than this are not re-queued after a restart


@dataclass
class Dispatcher:
    ambulances: dict[str, dict] = field(default_factory=dict)   # latest status per unit
    hospitals: dict[str, dict] = field(default_factory=dict)
    reserved: dict[str, str] = field(default_factory=dict)      # ambulance_id -> incident_id
    reserved_at: dict[str, float] = field(default_factory=dict)  # ambulance_id -> when we sent the order
    dispatched: set[str] = field(default_factory=set)
    waiting: dict[str, dict] = field(default_factory=dict)      # confirmed, no unit free yet
    standby_sent: set[str] = field(default_factory=set)
    rider_active: dict[str, str] = field(default_factory=dict)  # rider_id -> incident of their last dispatch

    def rebuild(self, order_log: list[dict], incident_log: list[dict] | None = None, now: float = 0.0) -> int:
        """Rebuild from our own output (dispatch_orders) and our input (incidents).

        Confirmed incidents that never got an order (no unit was free when the stage died)
        go back into the waiting queue, so a crash of this stage can't drop a queued patient.
        """
        for o in order_log:
            if o.get("incident_id"):
                self.dispatched.add(o["incident_id"])
                if o.get("ambulance_id"):
                    self.reserved[o["ambulance_id"]] = o["incident_id"]
                    self.reserved_at[o["ambulance_id"]] = o.get("ts", 0.0)
                if o.get("rider_id"):
                    self.rider_active[o["rider_id"]] = o["incident_id"]
        for inc in incident_log or []:
            if (inc.get("status") == "CONFIRMED" and inc["incident_id"] not in self.dispatched
                    and now - inc.get("decided_at", 0) < RIDER_COVER_S):
                self.waiting[inc["incident_id"]] = inc
        return len(self.dispatched)

    # --- inputs ---------------------------------------------------------------------
    def on_ambulance(self, a: dict, now: float) -> list[tuple[str, str, dict]]:
        aid = a.get("ambulance_id")
        if not aid:
            return []
        self.ambulances[aid] = a
        if a.get("state") == "AVAILABLE" and self.reserved.get(aid):
            finished = a.get("last_incident") == self.reserved[aid]
            # Free, idle and not on our job 15 s after the order: the order was never taken
            # (e.g. the simulator restarted). Release the unit instead of holding it forever.
            stale = a.get("incident_id") is None and now - self.reserved_at.get(aid, 0.0) > STALE_RESERVATION_S
            if finished or stale:
                self.reserved.pop(aid, None)
                self.reserved_at.pop(aid, None)
        return self._retry_waiting(now)

    def on_hospital(self, h: dict) -> None:
        if h.get("hospital_id"):
            self.hospitals[h["hospital_id"]] = h

    def on_incident(self, inc: dict, now: float) -> list[tuple[str, str, dict]]:
        iid = inc["incident_id"]
        if inc["status"] == "SUSPECTED" and inc.get("severity", 0) >= 55 and iid not in self.standby_sent:
            unit = self._best_unit(inc)
            if unit:
                self.standby_sent.add(iid)
                a, km = unit
                return [("notifications", iid, {
                    "event_id": f"{iid}:standby", "incident_id": iid, "kind": "AMBULANCE_STANDBY",
                    "to": a["ambulance_id"], "ts": now,
                    "text": f"Possible high-speed fall {km:.1f} km away. Stand by; confirming in seconds.",
                })]
            return []
        if inc["status"] != "CONFIRMED" or iid in self.dispatched:
            return []
        if self.rider_active.get(inc["rider_id"]) in self.reserved.values():
            # This rider's last ambulance is still on that job (e.g. a replay re-raised the fall
            # after a restart). Never send a second ambulance; tell the control room instead.
            self.dispatched.add(iid)
            return [("notifications", iid, {
                "event_id": f"{iid}:covered", "incident_id": iid, "kind": "ALREADY_COVERED", "ts": now,
                "to": "control_room", "text": f"{inc.get('rider_name') or inc['rider_id']} already has an ambulance on the way.",
            })]
        return self._dispatch(inc, now)

    def on_tick(self, now: float) -> list[tuple[str, str, dict]]:
        return self._retry_waiting(now)

    # --- decisions ------------------------------------------------------------------
    def _free_units(self) -> list[dict]:
        return [a for a in self.ambulances.values()
                if a.get("state") == "AVAILABLE" and a["ambulance_id"] not in self.reserved]

    def _best_unit(self, inc: dict) -> tuple[dict, float] | None:
        best = None
        for a in self._free_units():
            km = road_km(a["lat"], a["lon"], inc["lat"], inc["lon"])
            if best is None or km < best[1]:
                best = (a, km)
        return best

    def _best_hospital(self, inc: dict) -> tuple[dict, float] | None:
        need_level1 = inc.get("band") == "CRITICAL"
        best = None
        for h in self.hospitals.values():
            if h.get("trauma_beds_free", 0) <= 0:
                continue
            if need_level1 and h.get("trauma_level", 2) != 1:
                continue
            km = road_km(inc["lat"], inc["lon"], h["lat"], h["lon"])
            if best is None or km < best[1]:
                best = (h, km)
        if best is None and need_level1:  # no level-1 bed: nearest with any bed beats waiting
            return self._best_hospital({**inc, "band": "SERIOUS"})
        return best

    def _dispatch(self, inc: dict, now: float) -> list[tuple[str, str, dict]]:
        iid = inc["incident_id"]
        unit = self._best_unit(inc)
        if unit is None:
            if iid not in self.waiting:
                self.waiting[iid] = inc
                return [("notifications", iid, {
                    "event_id": f"{iid}:no_unit", "incident_id": iid, "kind": "ESCALATION", "ts": now,
                    "to": "control_room",
                    "text": "No ambulance free. Escalated to control room; will dispatch the first unit that frees up.",
                })]
            return []
        a, km_scene = unit
        hosp = self._best_hospital(inc)
        h, km_hosp = hosp if hosp else (None, 0.0)
        eta_scene = eta_min(km_scene, AMBULANCE_KMH)
        eta_hosp = eta_min(km_hosp, AMBULANCE_KMH)
        elapsed_min = max(0.0, (now - inc["impact_ts"]) / 60.0)
        budget_left = GOLDEN_HOUR_MIN - elapsed_min - eta_scene - eta_hosp
        self.dispatched.add(iid)
        self.reserved[a["ambulance_id"]] = iid
        self.reserved_at[a["ambulance_id"]] = now
        self.rider_active[inc["rider_id"]] = iid
        self.waiting.pop(iid, None)
        order = {
            "event_id": f"{iid}:dispatch",
            "incident_id": iid,
            "ts": now,
            "impact_ts": inc["impact_ts"],
            "rider_id": inc["rider_id"],
            "band": inc.get("band"),
            "severity": inc.get("severity"),
            "scene": {"lat": inc["lat"], "lon": inc["lon"]},
            "ambulance_id": a["ambulance_id"],
            "ambulance_from": {"lat": a["lat"], "lon": a["lon"]},
            "km_to_scene": round(km_scene, 2),
            "eta_scene_min": round(eta_scene, 1),
            "hospital_id": h["hospital_id"] if h else None,
            "hospital_name": h.get("name") if h else None,
            "km_to_hospital": round(km_hosp, 2),
            "eta_hospital_min": round(eta_hosp, 1),
            "impact_to_dispatch_s": round(now - inc["impact_ts"], 1),
            "golden_hour_min_left_at_handover": round(budget_left, 1),
        }
        name = inc.get("rider_name") or inc["rider_id"]
        notes = [
            ("dispatch_orders", iid, order),
            ("notifications", iid, {
                "event_id": f"{iid}:crew", "incident_id": iid, "kind": "AMBULANCE_DISPATCH", "ts": now,
                "to": a["ambulance_id"],
                "text": f"{inc.get('band')} two-wheeler crash. {km_scene:.1f} km, ETA {eta_scene:.0f} min. "
                        f"Take to {order['hospital_name'] or 'nearest hospital'}.",
            }),
            ("notifications", iid, {
                "event_id": f"{iid}:family", "incident_id": iid, "kind": "FAMILY_SMS", "ts": now,
                "to": f"family of {name}",
                "text": f"{name} has had a fall. Ambulance {a['ambulance_id']} is on the way "
                        f"(about {eta_scene:.0f} min) and will take them to {order['hospital_name'] or 'hospital'}.",
            }),
        ]
        if h:
            notes.append(("notifications", iid, {
                "event_id": f"{iid}:hospital", "incident_id": iid, "kind": "HOSPITAL_PREALERT", "ts": now,
                "to": h["hospital_id"],
                "text": f"Incoming {inc.get('band')} two-wheeler trauma, impact about "
                        f"{inc['candidate'].get('speed_before_kmh', 0):.0f} km/h, {inc['candidate'].get('peak_g', 0):.1f} g. "
                        f"Arrival in about {eta_scene + eta_hosp:.0f} min.",
            }))
        return notes

    def _retry_waiting(self, now: float) -> list[tuple[str, str, dict]]:
        out: list[tuple[str, str, dict]] = []
        for iid, inc in sorted(self.waiting.items(), key=lambda kv: -kv[1].get("severity", 0)):
            if not self._free_units():
                break
            out += self._dispatch(inc, now)
        return out
