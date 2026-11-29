"""Golden Hour on your own computer: no Kafka, no installs, just Python 3.10+.

    python scripts/local_demo.py                # control room on http://localhost:8080
    python scripts/local_demo.py --quiet-city   # no random events: only your button presses
    python scripts/local_demo.py --watch R07    # also print every reading from rider R07
    python scripts/local_demo.py --port 9000

It runs the SAME code as the five Condense apps (simulator, impact detector, crash verifier,
dispatcher, control room). The only difference: an in-memory message bus with the same ten topic
names stands in for Condense's Kafka. The terminal prints every message as it moves between stages,
so you can follow a crash from the first reading to the ambulance.

What you'll see in the terminal for one crash:
  SIMULATOR  -> sim_truth          the ground truth ("a crash, on purpose"); only the scoreboard reads it
  SIMULATOR  -> rider_telemetry    the impact reading, then the next readings of that rider
  DETECTOR   -> impact_candidates  "this could be a crash" (potholes land here too, on purpose)
  VERIFIER   -> incidents          SUSPECTED, then CONFIRMED or DISMISSED, with the reason
  DISPATCHER -> dispatch_orders    which ambulance, which hospital, ETA
  DISPATCHER -> notifications      crew, hospital pre-alert, family
  SIMULATOR  -> ambulance_status   the ambulance changing state as it drives
"""
from __future__ import annotations

import argparse
import os
import queue
import sys
import threading
import time
import webbrowser
from http.server import ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # Windows consoles
except Exception:
    pass

from golden.detector import Detector  # noqa: E402
from golden.dispatcher import Dispatcher  # noqa: E402
from golden.sim import Sim  # noqa: E402
from golden.verifier import Verifier  # noqa: E402
import stages.dashboard as dash  # noqa: E402

# ---------------------------------------------------------------- terminal trace
USE_COLOR = sys.stdout.isatty() and os.name != "nt" or os.environ.get("FORCE_COLOR")
C = {"SIMULATOR": "36", "DETECTOR": "33", "VERIFIER": "35", "DISPATCHER": "31", "CONTROL ROOM": "32"}


def paint(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if USE_COLOR else text


def say(stage: str, topic: str, text: str) -> None:
    stamp = time.strftime("%H:%M:%S")
    print(f"{stamp}  {paint(f'{stage:<12}', C.get(stage, '0'))} -> {topic:<18} {text}", flush=True)


class Trace:
    def __init__(self, watch: str | None) -> None:
        self.watch = {watch} if watch else set()
        self.follow: dict[str, float] = {}       # rider -> follow until (after an impact)
        self.amb_state: dict[str, str] = {}
        self.readings = 0
        self.last_summary = time.time()

    def __call__(self, topic: str, ev: dict) -> None:
        now = time.time()
        if topic == "rider_telemetry":
            self.readings += 1
            rid = ev["rider_id"]
            if rid in self.watch or self.follow.get(rid, 0) > now:
                say("SIMULATOR", topic, f"{rid} {ev['rider_name']:<8} {ev['speed_kmh']:>5.1f} km/h  "
                                         f"{ev['accel_g']:>4.1f} g  lean {ev['tilt_deg']:>4.1f}°  "
                                         f"ignition {'on' if ev['ignition'] else 'off'}")
            if now - self.last_summary >= 15:
                print(paint(f"          ... {self.readings} rider readings in the last 15 s "
                            f"(24 riders x 1 per second); only interesting ones are printed", "2"), flush=True)
                self.readings, self.last_summary = 0, now
        elif topic == "sim_truth":
            print()
            say("SIMULATOR", topic, f"ground truth: {ev['kind'].replace('_', ' ').upper()} on {ev['rider_name']} "
                                    f"({ev['rider_id']}); needs help: {'yes' if ev['needs_help'] else 'no'}")
            self.follow[ev["rider_id"]] = now + 15
        elif topic == "impact_candidates":
            say("DETECTOR", topic, f"{ev['rider_id']} possible crash: {', '.join(ev['triggers'])}")
        elif topic == "incidents":
            say("VERIFIER", topic, f"{ev['rider_id']} {ev['status']}: {ev['reason']}"
                                   + (f"  [severity {ev['severity']} {ev['band']}]" if ev['status'] == 'CONFIRMED' else ""))
            if ev["status"] != "SUSPECTED":
                self.follow.pop(ev["rider_id"], None)
        elif topic == "dispatch_orders":
            say("DISPATCHER", topic, f"{ev['ambulance_id']} to {ev['rider_id']}: {ev['km_to_scene']} km, "
                                     f"ETA {ev['eta_scene_min']:.0f} min, then {ev['hospital_name']}  "
                                     f"(impact -> dispatch {ev['impact_to_dispatch_s']} s)")
        elif topic == "notifications":
            say("DISPATCHER", topic, f"{ev['kind']}: {ev['text']}")
        elif topic == "ambulance_status":
            if self.amb_state.get(ev["ambulance_id"]) != ev["state"]:
                if ev["ambulance_id"] in self.amb_state:
                    say("SIMULATOR", topic, f"{ev['ambulance_id']} is now {ev['state'].replace('_', ' ').lower()}")
                self.amb_state[ev["ambulance_id"]] = ev["state"]
        elif topic == "sim_commands":
            say("CONTROL ROOM", topic, f"button pressed: {ev.get('kind')}")
        elif topic == "rider_responses":
            say("CONTROL ROOM", topic, f"{ev['rider_id']} tapped \"{'I am OK' if ev['response'] == 'ok' else 'Send help'}\"")


# ---------------------------------------------------------------- the bus
class Bus:
    """Ten topics, delivered in order to every stage that subscribes, like Kafka would."""

    def __init__(self, trace: Trace) -> None:
        self.inbox: "queue.Queue[tuple[str, dict]]" = queue.Queue()
        self.trace = trace
        self.counts: dict[str, int] = {}

    def publish(self, topic: str, ev: dict) -> None:
        self.inbox.put((topic, ev))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--quiet-city", action="store_true", help="no random events; only your button presses")
    ap.add_argument("--every", type=float, default=20.0, help="average seconds between random events")
    ap.add_argument("--watch", help="print every reading of this rider, e.g. R07")
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    trace = Trace(args.watch)
    bus = Bus(trace)
    sim = Sim(riders=24, seed=7, scenario_every_s=args.every)
    sim.auto = not args.quiet_city
    det, ver, dis = Detector(), Verifier(), Dispatcher()

    # The control room's buttons and self-test publish onto the bus instead of Kafka.
    dash.produce = lambda t, key, ev: bus.publish(t, ev)
    os.environ.setdefault("SIM_RIDERS", "24")

    def deliver(topic: str, ev: dict, now: float) -> None:
        """Route one message to every subscriber, exactly as the pipeline canvas wires them."""
        dash.STATE.apply(topic, ev)                     # control room reads every topic
        trace(topic, ev)
        outs: list[tuple[str, dict]] = []
        if topic == "rider_telemetry":                  # -> detector, verifier
            c = det.on_telemetry(ev)
            if c:
                outs.append(("impact_candidates", c))
            outs += [("incidents", e) for e in ver.on_telemetry(ev, now)]
        elif topic == "impact_candidates":              # -> verifier
            outs += [("incidents", e) for e in ver.on_candidate(ev, now)]
        elif topic == "rider_responses":                # -> verifier
            outs += [("incidents", e) for e in ver.on_response(ev, now)]
        elif topic == "incidents":                      # -> dispatcher
            outs += [(t, e) for t, _, e in dis.on_incident(ev, now)]
        elif topic == "ambulance_status":               # -> dispatcher
            outs += [(t, e) for t, _, e in dis.on_ambulance(ev, now)]
        elif topic == "hospital_status":                # -> dispatcher
            dis.on_hospital(ev)
        elif topic == "dispatch_orders":                # -> simulator (drives the ambulance)
            sim.on_dispatch(ev, now)
        elif topic == "sim_commands":                   # -> simulator (buttons, self-test)
            outs += [(t, e) for t, _, e in sim.on_command(ev, now)]
        for t, e in outs:
            bus.publish(t, e)

    def run() -> None:
        next_sim = time.time()
        while True:
            now = time.time()
            if now >= next_sim:
                for t, _, e in sim.step(now, 1.0):
                    bus.publish(t, e)
                next_sim += 1.0
            for e in ver.on_tick(now):
                bus.publish("incidents", e)
            for t, _, e in dis.on_tick(now):
                bus.publish(t, e)
            while True:
                try:
                    t, e = bus.inbox.get_nowait()
                except queue.Empty:
                    break
                deliver(t, e, time.time())
            time.sleep(0.05)

    threading.Thread(target=run, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), dash.Handler)
    url = f"http://localhost:{args.port}"
    print(paint("Golden Hour, local mode", "1"))
    print(f"  Control room: {url}")
    print("  Same stage code as on Condense; an in-memory bus replaces Kafka. All data is simulated.")
    print("  " + ("Quiet city: only your button presses cause events." if args.quiet_city
                  else f"A random event about every {args.every:.0f} s. Press the buttons on the map for more."))
    print("  Ctrl+C to stop.\n")
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


if __name__ == "__main__":
    main()
