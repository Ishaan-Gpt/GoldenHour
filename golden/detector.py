"""Stage 1: impact detector. Wide net, high recall.

Reads rider telemetry (1 Hz) and flags any sample that *could* be a crash. Precision is
the verifier's job; this stage must never miss a real fall. Potholes and speed breakers
will also trip it, on purpose.
"""
from __future__ import annotations

from dataclasses import dataclass, field

IMPACT_G = 3.0          # peak acceleration that always gets a second look
TILT_DOWN_DEG = 60.0    # lean angle at which a two-wheeler is on its side
SLIDE_DROP_KMH = 15.0   # a low-side slide: big speed drop with the bike going down
DEBOUNCE_S = 5.0        # one candidate per rider per 5 s (30 s hid a real slide after a pothole)


@dataclass
class _Rider:
    last: dict | None = None
    last_candidate_ts: float = -1e9
    last_candidate_g: float = 0.0


@dataclass
class Detector:
    riders: dict[str, _Rider] = field(default_factory=dict)

    def on_telemetry(self, ev: dict) -> dict | None:
        rid = ev.get("rider_id")
        if not rid or "ts" not in ev:
            return None
        r = self.riders.setdefault(rid, _Rider())
        prev, r.last = r.last, ev
        if prev is not None and ev["ts"] <= prev["ts"]:
            return None  # late or duplicate sample
        if prev is None:
            # First sample we have for this rider (start-up, or replay after a crash of this
            # stage). Without history we can't see a speed drop or a tilt change, but a big
            # impact must still count: a dying phone may send only this one sample.
            prev = {"ts": ev["ts"] - 1, "speed_kmh": ev.get("speed_kmh", 0.0), "tilt_deg": ev.get("tilt_deg", 0.0)}
        g = float(ev.get("accel_g", 1.0))
        tilt = float(ev.get("tilt_deg", 0.0))
        speed_before = float(prev.get("speed_kmh", 0.0))
        speed_now = float(ev.get("speed_kmh", 0.0))
        drop = speed_before - speed_now
        triggers = []
        if g >= IMPACT_G:
            triggers.append(f"impact {g:.1f} g")
        if tilt >= TILT_DOWN_DEG and float(prev.get("tilt_deg", 0.0)) < TILT_DOWN_DEG:
            triggers.append(f"bike went down ({tilt:.0f}\N{DEGREE SIGN})")
        if drop >= SLIDE_DROP_KMH and tilt >= 35:
            triggers.append(f"slide: {speed_before:.0f}\N{RIGHTWARDS ARROW}{speed_now:.0f} km/h")
        if not triggers:
            return None
        went_down = tilt >= TILT_DOWN_DEG and float(prev.get("tilt_deg", 0.0)) < TILT_DOWN_DEG
        if ev["ts"] - r.last_candidate_ts < DEBOUNCE_S and not went_down and g <= r.last_candidate_g:
            return None  # an echo of the last bump; a fall or a harder hit always gets through
        r.last_candidate_ts, r.last_candidate_g = ev["ts"], g
        return {
            "incident_id": f"{rid}-{int(ev['ts'] * 1000)}",  # deterministic: replays give the same id
            "rider_id": rid,
            "rider_name": ev.get("rider_name"),
            "ts": ev["ts"],
            "lat": ev["lat"],
            "lon": ev["lon"],
            "speed_before_kmh": speed_before,
            "speed_after_kmh": speed_now,
            "peak_g": g,
            "tilt_deg": tilt,
            "ignition": ev.get("ignition", True),
            "triggers": triggers,
        }
