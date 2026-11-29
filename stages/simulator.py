"""Condense INPUT connector: the simulated city (riders, ambulances, hospitals).

Publishes rider_telemetry (1 Hz per rider), ambulance_status, hospital_status and sim_truth.
Listens to dispatch_orders (to drive the ambulances) and sim_commands (demo buttons).
"""
from __future__ import annotations

import logging
import queue
import threading
import time

from common.kafka_io import decode, env, make_consumer, make_producer, topic, unprefix
from golden.sim import Sim

log = logging.getLogger("simulator")


def _listen(q: "queue.Queue[tuple[str, dict]]", stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            c = make_consumer(env("SIM_CONSUMER_GROUP", "goldenhour_sim"), ["dispatch_orders", "sim_commands"],
                              auto_offset_reset="latest", enable_auto_commit=True)
            while not stop.is_set():
                for tp, records in c.poll(timeout_ms=300).items():
                    for r in records:
                        ev = decode(r.value)
                        if ev:
                            q.put((unprefix(tp.topic), ev))
        except Exception as exc:  # broker blip: reconnect
            log.warning("listener reconnecting: %s", exc)
            time.sleep(2)


def main() -> None:
    sim = Sim(
        riders=int(env("SIM_RIDERS", "24")),
        seed=int(env("SIM_SEED", "7")),
        time_scale=float(env("SIM_AMBULANCE_TIME_SCALE", "10")),
        scenario_every_s=float(env("SIM_SCENARIO_EVERY_S", "20")),
    )
    sim.auto = env("SIM_AUTO", "true").lower() != "false"
    producer = make_producer()
    q: "queue.Queue[tuple[str, dict]]" = queue.Queue()
    stop = threading.Event()
    threading.Thread(target=_listen, args=(q, stop), daemon=True).start()
    tick = float(env("SIM_TICK_S", "1.0"))
    log.info("simulator up: %d riders, %d ambulances", len(sim.riders), len(sim.ambulances))
    next_t = time.time()
    sent = 0
    try:
        while True:
            now = time.time()
            outs = []
            while not q.empty():
                t, ev = q.get_nowait()
                if t == "dispatch_orders":
                    sim.on_dispatch(ev, now)
                elif t == "sim_commands":
                    outs += sim.on_command(ev, now)
            outs += sim.step(now, tick)
            for t, key, ev in outs:
                producer.send(topic(t), key=key, value=ev)
            sent += len(outs)
            producer.flush(timeout=10)
            next_t += tick
            time.sleep(max(0.0, next_t - time.time()))
            if int(now) % 30 == 0:
                log.info("sent %d events", sent)
    finally:
        stop.set()
        producer.flush(timeout=5)
