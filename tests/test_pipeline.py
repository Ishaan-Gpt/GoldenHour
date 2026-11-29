"""Core rules, tested without Kafka. Run: python -m unittest discover -s tests -v"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from golden.detector import Detector  # noqa: E402
from golden.dispatcher import Dispatcher  # noqa: E402
from golden.verifier import Verifier  # noqa: E402


def tel(ts, speed, g=1.0, tilt=0.0, ignition=True, rider="R01"):
    return {"rider_id": rider, "rider_name": "Test", "ts": ts, "lat": 12.93, "lon": 77.62,
            "speed_kmh": speed, "accel_g": g, "tilt_deg": tilt, "ignition": ignition}


class DetectorTest(unittest.TestCase):
    def test_normal_riding_is_quiet(self):
        d = Detector()
        self.assertTrue(all(d.on_telemetry(tel(t, 35, g=1.8, tilt=12)) is None for t in range(60)))

    def test_impact_is_flagged(self):
        d = Detector()
        d.on_telemetry(tel(0, 40))
        c = d.on_telemetry(tel(1, 2, g=7.0, tilt=80))
        self.assertIsNotNone(c)
        self.assertEqual(c["incident_id"], "R01-1000")

    def test_low_g_slide_is_flagged(self):
        d = Detector()
        d.on_telemetry(tel(0, 38))
        self.assertIsNotNone(d.on_telemetry(tel(1, 14, g=2.2, tilt=62)))

    def test_first_sample_after_restart_still_catches_a_big_impact(self):
        self.assertIsNotNone(Detector().on_telemetry(tel(5, 1, g=8.0, tilt=85)))

    def test_fall_right_after_a_pothole_is_not_debounced(self):
        d = Detector()
        d.on_telemetry(tel(0, 35))
        self.assertIsNotNone(d.on_telemetry(tel(1, 33, g=4.0)))           # pothole
        d.on_telemetry(tel(2, 34))
        self.assertIsNotNone(d.on_telemetry(tel(4, 1, g=6.0, tilt=80)))   # crash 3 s later


class VerifierTest(unittest.TestCase):
    def cand(self, d, *samples):
        out = None
        for s in samples:
            out = d.on_telemetry(s) or out
        return out

    def test_pothole_is_dismissed(self):
        d, v = Detector(), Verifier()
        c = self.cand(d, tel(0, 35), tel(1, 33, g=4.5))
        self.assertEqual(v.on_candidate(c, 1)[0]["status"], "SUSPECTED")
        v.on_telemetry(tel(2, 34), 2)
        out = v.on_telemetry(tel(3, 35), 3)
        self.assertEqual(out[0]["status"], "DISMISSED")

    def test_crash_is_confirmed_after_the_window(self):
        d, v = Detector(), Verifier()
        c = self.cand(d, tel(0, 40), tel(1, 1, g=7, tilt=82))
        v.on_candidate(c, 1)
        out = []
        for t in range(2, 15):
            out += v.on_telemetry(tel(t, 0, tilt=84), t)
        self.assertEqual([e["status"] for e in out], ["CONFIRMED"])
        self.assertEqual(out[0]["band"], "CRITICAL")

    def test_im_ok_dismisses(self):
        d, v = Detector(), Verifier()
        v.on_candidate(self.cand(d, tel(0, 12), tel(1, 0, g=3.2, tilt=80)), 1)
        self.assertEqual(v.on_response({"rider_id": "R01", "response": "ok"}, 4)[0]["status"], "DISMISSED")

    def test_silent_device_is_confirmed(self):
        d, v = Detector(), Verifier()
        v.on_candidate(self.cand(d, tel(0, 40), tel(1, 0, g=8, tilt=88)), 100)
        self.assertEqual(v.on_tick(105), [])
        self.assertEqual(v.on_tick(109)[0]["status"], "CONFIRMED")

    def test_parked_bike_is_dismissed(self):
        d, v = Detector(), Verifier()
        c = self.cand(d, tel(0, 0, ignition=False), tel(1, 0, g=2.5, tilt=85, ignition=False))
        self.assertEqual(v.on_candidate(c, 1)[0]["status"], "DISMISSED")

    def test_rebuild_does_not_reopen_closed_incidents(self):
        d, v = Detector(), Verifier()
        c = self.cand(d, tel(0, 35), tel(1, 33, g=4.5))
        log = v.on_candidate(c, 1) + v.on_telemetry(tel(2, 34), 2) + v.on_telemetry(tel(3, 35), 3)
        v2 = Verifier()
        self.assertEqual(v2.rebuild(log, 10), 0)
        self.assertEqual(v2.on_candidate(c, 11), [])  # replayed candidate is ignored


class DispatcherTest(unittest.TestCase):
    def setUp(self):
        self.d = Dispatcher()
        for aid, lat in (("A1", 12.93), ("A2", 13.03)):
            self.d.on_ambulance({"ambulance_id": aid, "lat": lat, "lon": 77.62, "state": "AVAILABLE"}, 0)
        self.d.on_hospital({"hospital_id": "H1", "name": "H1", "lat": 12.95, "lon": 77.60,
                            "trauma_level": 1, "trauma_beds_free": 1})

    def confirmed(self, iid="R01-1", rider="R01"):
        return {"incident_id": iid, "status": "CONFIRMED", "rider_id": rider, "rider_name": "Test",
                "lat": 12.931, "lon": 77.621, "impact_ts": 0, "band": "CRITICAL", "severity": 80,
                "candidate": {"speed_before_kmh": 40, "peak_g": 7}}

    def test_nearest_unit_and_hospital(self):
        out = self.d.on_incident(self.confirmed(), 12)
        order = [e for t, _, e in out if t == "dispatch_orders"][0]
        self.assertEqual(order["ambulance_id"], "A1")
        self.assertEqual(order["hospital_id"], "H1")
        self.assertEqual({e["kind"] for t, _, e in out if t == "notifications"},
                         {"AMBULANCE_DISPATCH", "FAMILY_SMS", "HOSPITAL_PREALERT"})

    def test_replay_never_sends_a_second_ambulance(self):
        out = self.d.on_incident(self.confirmed(), 12)
        self.assertEqual(self.d.on_incident(self.confirmed(), 13), [])
        d2 = Dispatcher()
        d2.rebuild([e for t, _, e in out if t == "dispatch_orders"])
        self.assertEqual(d2.on_incident(self.confirmed(), 14), [])
        # a new incident id for the same rider (re-raised after a restart) is covered, not re-dispatched
        again = self.d.on_incident(self.confirmed(iid="R01-9"), 20)
        self.assertEqual([e["kind"] for _, _, e in again], ["ALREADY_COVERED"])

    def test_queues_when_no_unit_free_and_survives_restart(self):
        for aid in ("A1", "A2"):
            self.d.on_ambulance({"ambulance_id": aid, "lat": 12.9, "lon": 77.6, "state": "EN_ROUTE"}, 0)
        out = self.d.on_incident(self.confirmed(), 12)
        self.assertEqual(out[0][2]["kind"], "ESCALATION")
        d2 = Dispatcher()
        d2.rebuild([], [dict(self.confirmed(), decided_at=12)], now=20)
        d2.on_hospital({"hospital_id": "H1", "name": "H1", "lat": 12.95, "lon": 77.6,
                        "trauma_level": 1, "trauma_beds_free": 1})
        out = d2.on_ambulance({"ambulance_id": "A1", "lat": 12.93, "lon": 77.62, "state": "AVAILABLE"}, 30)
        self.assertIn("dispatch_orders", [t for t, _, _ in out])

    def test_restarted_simulator_does_not_strand_units(self):
        out = self.d.on_incident(self.confirmed(), 12)
        d2 = Dispatcher()
        d2.rebuild([e for t, _, e in out if t == "dispatch_orders"])
        d2.on_hospital({"hospital_id": "H1", "name": "H1", "lat": 12.95, "lon": 77.6,
                        "trauma_level": 1, "trauma_beds_free": 1})
        # the simulator restarted: A1 reports free with no job history
        d2.on_ambulance({"ambulance_id": "A1", "lat": 12.93, "lon": 77.62, "state": "AVAILABLE"}, 100)
        again = d2.on_incident(self.confirmed(iid="R01-50"), 101)
        self.assertIn("dispatch_orders", [t for t, _, _ in again])


if __name__ == "__main__":
    unittest.main()
