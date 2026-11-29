"""Simulated riders, ambulances and hospitals. Pure logic: step(now) returns events.

The same class drives the Condense input connector (stages/simulator.py) and the offline
benchmark (bench/benchmark.py), so the benchmark measures exactly what the demo shows.
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from .geo import haversine_km, step_towards
from .world import AMBULANCE_BASES, HOSPITALS, PLACES, RIDER_NAMES, ROUTES, SCENARIO_WEIGHTS, SCENARIOS

Out = tuple[str, str, dict]


@dataclass
class Rider:
    rider_id: str
    name: str
    route: list[tuple[float, float]]
    leg: int = 0
    lat: float = 0.0
    lon: float = 0.0
    cruise: float = 32.0
    speed: float = 0.0
    tilt: float = 0.0
    ignition: bool = True
    mode: str = "riding"          # riding | parked | down | silent | picked_up | slow_after
    mode_until: float = 0.0
    script: list[dict] = field(default_factory=list)  # pending per-second overrides
    seq: int = 0


@dataclass
class Ambulance:
    ambulance_id: str
    base: str
    lat: float
    lon: float
    state: str = "AVAILABLE"      # AVAILABLE | EN_ROUTE | AT_SCENE | TO_HOSPITAL
    incident_id: str | None = None
    last_incident: str | None = None
    target: tuple[float, float] | None = None
    hospital: str | None = None
    rider_id: str | None = None
    state_until: float = 0.0


class Sim:
    def __init__(self, riders: int = 24, seed: int = 7, time_scale: float = 10.0,
                 ambulance_kmh: float = 28.0, scenario_every_s: float = 20.0):
        self.rng = random.Random(seed)
        self.time_scale = time_scale          # ambulances move this many times faster than real time (demo)
        self.ambulance_kmh = ambulance_kmh
        self.scenario_every_s = scenario_every_s
        self.riders: dict[str, Rider] = {}
        for i in range(riders):
            route = [PLACES[p] for p in ROUTES[i % len(ROUTES)]]
            r = Rider(f"R{i + 1:02d}", RIDER_NAMES[i % len(RIDER_NAMES)], route,
                      cruise=self.rng.uniform(24, 46))
            # start somewhere along the first leg
            f = self.rng.random()
            (a_lat, a_lon), (b_lat, b_lon) = route[0], route[1]
            r.lat, r.lon = a_lat + (b_lat - a_lat) * f, a_lon + (b_lon - a_lon) * f
            r.leg = 1
            r.speed = r.cruise
            self.riders[r.rider_id] = r
        self.ambulances = {aid: Ambulance(aid, base, *PLACES[base]) for aid, base in AMBULANCE_BASES.items()}
        self.hospitals = {}
        for h in HOSPITALS:
            lat, lon = PLACES[h["near"]]
            self.hospitals[h["hospital_id"]] = {
                "hospital_id": h["hospital_id"], "name": h["name"], "trauma_level": h["trauma_level"],
                "lat": lat + 0.004, "lon": lon + 0.004, "trauma_beds_total": h["beds"],
                "trauma_beds_free": h["beds"], "_release": [],
            }
        self.handled_dispatch: set[str] = set()
        self.next_scenario = 0.0
        self.last_hospital_pub = 0.0
        self.auto = True

    # ---------------------------------------------------------------- scenarios
    def trigger(self, kind: str, now: float, rider_id: str | None = None, cmd_id: str | None = None) -> list[Out]:
        if kind not in SCENARIOS:
            return []
        candidates = [r for r in self.riders.values() if r.mode == "riding" and not r.script]
        if rider_id:
            candidates = [r for r in candidates if r.rider_id == rider_id] or candidates
        if not candidates:
            return []
        r = self.rng.choice(candidates)
        rng = self.rng
        s: list[dict] = []
        if kind == "pothole":
            s = [{"g": rng.uniform(3.4, 5.8), "speed": r.cruise - rng.uniform(0, 6), "tilt": rng.uniform(3, 15)}]
        elif kind == "speed_breaker":
            s = [{"g": rng.uniform(3.0, 3.9), "speed": max(8.0, r.cruise - rng.uniform(10, 16)), "tilt": rng.uniform(2, 10)},
                 {"speed": max(10.0, r.cruise - 8)}]
        elif kind == "crash":
            s = [{"g": rng.uniform(4.5, 9.0), "speed": rng.uniform(0, 6), "tilt": rng.uniform(72, 90), "down": True}]
        elif kind == "crash_silent":
            s = [{"g": rng.uniform(5.0, 9.5), "speed": rng.uniform(0, 4), "tilt": rng.uniform(75, 90), "silent": True}]
        elif kind == "slide":
            s = [{"g": rng.uniform(1.8, 2.8), "speed": r.speed * 0.4, "tilt": rng.uniform(55, 70)},
                 {"g": rng.uniform(1.5, 2.6), "speed": rng.uniform(0, 3), "tilt": rng.uniform(78, 90), "down": True}]
        elif kind == "fall_ok":
            # low speed drop; rider gets up, taps "I'm OK" after a few seconds, rides off
            r.speed = min(r.speed, 14.0)
            s = [{"g": rng.uniform(2.8, 3.8), "speed": 0.0, "tilt": rng.uniform(70, 85), "hold": 4},
                 {"respond": "ok"}]
        elif kind == "parked_drop":
            r.mode, r.mode_until = "parked", now + 6
            r.speed, r.ignition = 0.0, False
            s = [{"wait": 4}, {"g": rng.uniform(2.0, 3.6), "speed": 0.0, "tilt": rng.uniform(80, 90), "hold": 25}]
        r.script = s
        truth = {"event_id": f"truth:{r.rider_id}:{int(now * 1000)}", "kind": kind, "rider_id": r.rider_id,
                 "rider_name": r.name, "ts": now, "needs_help": SCENARIOS[kind], "lat": r.lat, "lon": r.lon,
                 "cmd_id": cmd_id}
        return [("sim_truth", r.rider_id, truth)]

    def on_command(self, cmd: dict, now: float) -> list[Out]:
        if cmd.get("cmd") == "trigger":
            return self.trigger(cmd.get("kind", "crash"), now, cmd.get("rider_id"), cmd.get("cmd_id"))
        if cmd.get("cmd") == "auto":
            self.auto = bool(cmd.get("on", True))
        return []

    def on_dispatch(self, order: dict, now: float) -> None:
        iid = order.get("incident_id")
        if not iid or iid in self.handled_dispatch:
            return
        a = self.ambulances.get(order.get("ambulance_id", ""))
        if not a:
            return
        self.handled_dispatch.add(iid)
        a.state, a.incident_id, a.rider_id = "EN_ROUTE", iid, order.get("rider_id")
        a.target = (order["scene"]["lat"], order["scene"]["lon"])
        a.hospital = order.get("hospital_id")

    # ---------------------------------------------------------------- the clock
    def step(self, now: float, dt: float = 1.0) -> list[Out]:
        out: list[Out] = []
        if self.auto and now >= self.next_scenario:
            if self.next_scenario:
                kind = self.rng.choices(list(SCENARIO_WEIGHTS), weights=list(SCENARIO_WEIGHTS.values()))[0]
                out += self.trigger(kind, now)
            self.next_scenario = now + self.rng.expovariate(1.0 / self.scenario_every_s)
        for r in self.riders.values():
            out += self._step_rider(r, now, dt)
        for a in self.ambulances.values():
            out += self._step_ambulance(a, now, dt)
        for h in self.hospitals.values():
            for t in list(h["_release"]):
                if now >= t:
                    h["_release"].remove(t)
                    h["trauma_beds_free"] = min(h["trauma_beds_total"], h["trauma_beds_free"] + 1)
        if now - self.last_hospital_pub >= 5:
            self.last_hospital_pub = now
            for h in self.hospitals.values():
                pub = {k: v for k, v in h.items() if not k.startswith("_")}
                pub.update({"event_id": f"{h['hospital_id']}:{int(now)}", "ts": now})
                out.append(("hospital_status", h["hospital_id"], pub))
        return out

    def _step_rider(self, r: Rider, now: float, dt: float) -> list[Out]:
        g = 1.0 + self.rng.gauss(0, 0.12)
        respond = None
        if r.mode in ("picked_up", "silent"):
            if now < r.mode_until:
                return []
            self._respawn(r)
        if r.mode == "parked" and now >= r.mode_until and not r.script:
            r.mode, r.ignition, r.tilt = "riding", True, 0.0
        if r.script:
            step = r.script[0]
            if "wait" in step:
                step["wait"] -= 1
                if step["wait"] <= 0:
                    r.script.pop(0)
            else:
                g = step.get("g", g)
                if "speed" in step:
                    r.speed = step["speed"]
                if "tilt" in step:
                    r.tilt = step["tilt"]
                respond = step.get("respond")
                if step.get("down"):
                    r.mode, r.mode_until = "down", now + 600
                if step.get("silent"):
                    r.mode, r.mode_until = "silent", now + 600
                if step.get("hold", 0) > 1:
                    step["hold"] -= 1
                    step.pop("g", None)
                else:
                    r.script.pop(0)
                    if not r.script and r.mode == "parked":
                        r.mode_until = now + 20
        elif r.mode == "down":
            r.speed, g = 0.0, 1.0 + self.rng.gauss(0, 0.03)
            r.tilt = min(90.0, max(70.0, r.tilt + self.rng.gauss(0, 1)))
        elif r.mode == "riding":
            target = r.cruise + 6 * math.sin(now / 17.0 + hash(r.rider_id) % 7)
            r.speed += (target - r.speed) * 0.3 + self.rng.gauss(0, 1.2)
            r.speed = max(0.0, r.speed)
            r.tilt = abs(self.rng.gauss(0, 7))
            if self.rng.random() < 0.02:
                g += self.rng.uniform(0.4, 1.3)  # everyday bumps that must not alarm anyone
            self._advance(r, dt)
        out: list[Out] = []
        if respond:
            out.append(("rider_responses", r.rider_id, {
                "event_id": f"resp:{r.rider_id}:{int(now * 1000)}", "rider_id": r.rider_id,
                "response": respond, "ts": now, "source": "simulated rider app"}))
            r.mode, r.tilt = "riding", 0.0
        # A "silent" device still sends the impact sample (mode is set during this tick);
        # from the next tick on, the check at the top of this method returns nothing.
        r.seq += 1
        out.append(("rider_telemetry", r.rider_id, {
            "event_id": f"{r.rider_id}:{r.seq}", "seq": r.seq, "rider_id": r.rider_id, "rider_name": r.name,
            "ts": round(now, 3), "lat": round(r.lat, 6), "lon": round(r.lon, 6),
            "speed_kmh": round(r.speed, 1), "accel_g": round(max(0.0, g), 2), "tilt_deg": round(r.tilt, 1),
            "ignition": r.ignition, "simulated": True,
        }))
        return out

    def _advance(self, r: Rider, dt: float) -> None:
        tlat, tlon = r.route[r.leg]
        r.lat, r.lon, arrived = step_towards(r.lat, r.lon, tlat, tlon, r.speed * dt / 3600.0)
        if arrived:
            r.leg = (r.leg + 1) % len(r.route)

    def _respawn(self, r: Rider) -> None:
        r.mode, r.tilt, r.speed, r.ignition, r.script = "riding", 0.0, r.cruise, True, []
        r.lat, r.lon = r.route[0]
        r.leg = 1

    def _step_ambulance(self, a: Ambulance, now: float, dt: float) -> list[Out]:
        km = self.ambulance_kmh * self.time_scale * dt / 3600.0
        if a.state == "EN_ROUTE" and a.target:
            a.lat, a.lon, arrived = step_towards(a.lat, a.lon, *a.target, km)
            if arrived:
                a.state, a.state_until = "AT_SCENE", now + 8
        elif a.state == "AT_SCENE" and now >= a.state_until:
            rider = self.riders.get(a.rider_id or "")
            if rider and rider.mode in ("down", "silent"):
                # in the ambulance until it reaches the hospital (released below)
                rider.mode, rider.mode_until = "picked_up", now + 10_000
            h = self.hospitals.get(a.hospital or "")
            if h:
                a.state, a.target = "TO_HOSPITAL", (h["lat"], h["lon"])
            else:
                a.state = "AVAILABLE"
        elif a.state == "TO_HOSPITAL" and a.target:
            a.lat, a.lon, arrived = step_towards(a.lat, a.lon, *a.target, km)
            if arrived:
                h = self.hospitals.get(a.hospital or "")
                if h:
                    h["trauma_beds_free"] = max(0, h["trauma_beds_free"] - 1)
                    h["_release"].append(now + 240)
                rider = self.riders.get(a.rider_id or "")
                if rider and rider.mode == "picked_up":
                    rider.mode_until = now + 60  # treated, back on the road a minute later
                a.state, a.last_incident, a.incident_id, a.target = "AVAILABLE", a.incident_id, None, None
        return [("ambulance_status", a.ambulance_id, {
            "event_id": f"{a.ambulance_id}:{int(now * 10)}", "ambulance_id": a.ambulance_id, "base": a.base,
            "ts": round(now, 3), "lat": round(a.lat, 6), "lon": round(a.lon, 6), "state": a.state,
            "incident_id": a.incident_id, "last_incident": a.last_incident, "simulated": True,
        })]

    def distance_to_scene(self, a: Ambulance) -> float:
        return haversine_km(a.lat, a.lon, *a.target) if a.target else 0.0
