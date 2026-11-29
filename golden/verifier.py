"""Stage 2: crash verifier. The precision stage.

Every candidate becomes a SUSPECTED incident. The verifier then watches what the rider
does next and settles it with written evidence:

  DISMISSED  rider kept riding (pothole, speed breaker), bike was parked, or rider tapped "I'm OK"
  CONFIRMED  rider still down when the check window ends, device went silent after the
             impact, or rider asked for help

Rules are plain code, so every decision can be read and tested. State is rebuilt from
the `incidents` topic at start-up, so a restart never re-opens or double-confirms an incident.
"""
from __future__ import annotations

from dataclasses import dataclass, field

CHECK_WINDOW_S = 12.0     # how long we watch before confirming (also the "I'm OK" window)
SILENCE_S = 8.0           # device silent this long after an impact => confirm
RIDING_KMH = 12.0         # moving at least this fast, upright...
RIDING_SAMPLES = 2        # ...for this many samples => the rider is fine
DOWN_KMH = 5.0
UPRIGHT_DEG = 30.0
MERGE_S = 5.0             # a second trigger this soon is the same event, not a new one


def severity(c: dict, no_response: bool) -> tuple[int, str]:
    """0-100 score from impact speed and force. A rule of thumb, not a medical triage."""
    speed = float(c.get("speed_before_kmh", 0))
    g = float(c.get("peak_g", 1))
    score = min(55.0, speed * 1.0) + min(30.0, max(0.0, g - 2.0) * 5.0) + (15.0 if no_response else 0.0)
    score = int(round(min(100.0, score)))
    band = "CRITICAL" if score >= 70 else "SERIOUS" if score >= 40 else "MINOR"
    return score, band


@dataclass
class _Open:
    cand: dict
    opened_wall: float
    last_seen_wall: float
    last_ts: float
    riding_streak: int = 0
    down_samples: int = 0
    max_tilt: float = 0.0


@dataclass
class Verifier:
    open: dict[str, _Open] = field(default_factory=dict)       # incident_id -> state
    by_rider: dict[str, str] = field(default_factory=dict)     # rider_id -> open incident_id
    closed: set[str] = field(default_factory=set)

    # --- state rebuild -------------------------------------------------------------
    def rebuild(self, incident_log: list[dict], now_wall: float) -> int:
        """Replay our own output topic. Returns how many SUSPECTED incidents were re-opened."""
        last: dict[str, dict] = {}
        for ev in incident_log:
            if ev.get("incident_id"):
                last[ev["incident_id"]] = ev
        reopened = 0
        for iid, ev in last.items():
            if ev.get("status") == "SUSPECTED":
                cand = ev["candidate"]
                self.open[iid] = _Open(cand, now_wall, now_wall, cand["ts"])
                self.by_rider[cand["rider_id"]] = iid
                reopened += 1
            else:
                self.closed.add(iid)
        return reopened

    # --- inputs ---------------------------------------------------------------------
    def on_candidate(self, c: dict, now_wall: float) -> list[dict]:
        iid = c["incident_id"]
        if iid in self.closed or iid in self.open:
            return []  # replayed candidate
        out: list[dict] = []
        prev = self.by_rider.get(c.get("rider_id", ""))
        if prev:
            o = self.open[prev]
            if c["ts"] <= o.cand["ts"]:
                return []
            if c["ts"] - o.cand["ts"] <= MERGE_S:
                # Same event still unfolding (slide then fall, or bump then crash): keep one
                # incident, add the evidence, and keep watching.
                o.cand["triggers"] = list(dict.fromkeys(o.cand.get("triggers", []) + c.get("triggers", [])))
                o.cand["peak_g"] = max(float(o.cand.get("peak_g", 0)), float(c.get("peak_g", 0)))
                o.cand["tilt_deg"] = max(float(o.cand.get("tilt_deg", 0)), float(c.get("tilt_deg", 0)))
                o.cand["speed_after_kmh"] = c.get("speed_after_kmh", o.cand.get("speed_after_kmh"))
                o.cand.setdefault("impacts", [o.cand["ts"]]).append(c["ts"])
                o.riding_streak = 0
                return []
            # A new impact while we were still checking the last one (a pothole, then a
            # crash 6 s later): judge the newest impact, and say so.
            out += self._close(prev, "DISMISSED", now_wall, "superseded by a newer impact on the same rider")
        if not c.get("ignition", True) and float(c.get("speed_before_kmh", 0)) < DOWN_KMH:
            self.closed.add(iid)
            return out + [self._event("DISMISSED", c, now_wall,
                                      "bike was parked with ignition off (tipped over, nobody riding)")]
        self.open[iid] = _Open(c, now_wall, now_wall, c["ts"])
        self.by_rider[c["rider_id"]] = iid
        return out + [self._event("SUSPECTED", c, now_wall, "checking: " + ", ".join(c.get("triggers", [])))]

    def on_telemetry(self, ev: dict, now_wall: float) -> list[dict]:
        iid = self.by_rider.get(ev.get("rider_id", ""))
        if not iid:
            return []
        o = self.open[iid]
        if ev["ts"] <= o.cand["ts"]:
            return []  # the impact sample itself, or older
        if ev["ts"] <= o.last_ts:
            return []  # duplicate delivered again after a restart
        o.last_seen_wall = now_wall
        o.last_ts = max(o.last_ts, ev["ts"])
        speed = float(ev.get("speed_kmh", 0))
        tilt = float(ev.get("tilt_deg", 0))
        o.max_tilt = max(o.max_tilt, tilt)
        if speed >= RIDING_KMH and tilt < UPRIGHT_DEG:
            o.riding_streak += 1
        else:
            o.riding_streak = 0
        if speed < DOWN_KMH:
            o.down_samples += 1
        if o.riding_streak >= RIDING_SAMPLES:
            return self._close(iid, "DISMISSED", now_wall,
                               f"rider kept riding at {speed:.0f} km/h, upright (pothole or speed breaker)")
        if ev["ts"] - o.cand["ts"] >= CHECK_WINDOW_S and o.down_samples >= 3:
            return self._close(iid, "CONFIRMED", now_wall,
                               f"rider still down {ev['ts'] - o.cand['ts']:.0f} s after impact, "
                               f"no 'I'm OK' tap", no_response=True)
        return []

    def on_response(self, r: dict, now_wall: float) -> list[dict]:
        iid = self.by_rider.get(r.get("rider_id", ""))
        if not iid:
            return []
        if r.get("response") == "ok":
            return self._close(iid, "DISMISSED", now_wall, "rider tapped \"I'm OK\"")
        if r.get("response") == "help":
            return self._close(iid, "CONFIRMED", now_wall, "rider tapped \"Send help\"")
        return []

    def on_tick(self, now_wall: float) -> list[dict]:
        out: list[dict] = []
        for iid, o in list(self.open.items()):
            if now_wall - o.last_seen_wall >= SILENCE_S:
                out += self._close(iid, "CONFIRMED", now_wall,
                                   f"device silent for {now_wall - o.last_seen_wall:.0f} s after the impact",
                                   no_response=True)
            elif now_wall - o.opened_wall >= CHECK_WINDOW_S * 3:
                # Telemetry keeps arriving but never settles: fail safe towards help.
                out += self._close(iid, "CONFIRMED", now_wall, "unresolved after 36 s; failing safe",
                                   no_response=True)
        return out

    # --- helpers --------------------------------------------------------------------
    def _close(self, iid: str, status: str, now_wall: float, reason: str, no_response: bool = False) -> list[dict]:
        o = self.open.pop(iid)
        self.by_rider.pop(o.cand["rider_id"], None)
        self.closed.add(iid)
        ev = self._event(status, o.cand, now_wall, reason, no_response=no_response)
        ev["max_tilt_deg"] = o.max_tilt
        return [ev]

    @staticmethod
    def _event(status: str, c: dict, now_wall: float, reason: str, no_response: bool = False) -> dict:
        score, band = severity(c, no_response)
        evidence = list(c.get("triggers", []))
        if not any(t.startswith("slide") for t in evidence):
            evidence.append(f"{c.get('speed_before_kmh', 0):.0f}\N{RIGHTWARDS ARROW}{c.get('speed_after_kmh', 0):.0f} km/h")
        evidence.append(reason)
        return {
            "event_id": f"{c['incident_id']}:{status}",
            "incident_id": c["incident_id"],
            "status": status,
            "rider_id": c["rider_id"],
            "rider_name": c.get("rider_name"),
            "lat": c["lat"],
            "lon": c["lon"],
            "impact_ts": c["ts"],
            "decided_at": now_wall,
            "reason": reason,
            "evidence": evidence,
            "severity": score,
            "band": band,
            "candidate": c,
        }
