"""Condense custom TRANSFORM 3: incidents + ambulance_status + hospital_status -> dispatch_orders + notifications."""
import logging
import time

from common.kafka_io import read_log, run_stage
from golden.dispatcher import Dispatcher

log = logging.getLogger("dispatcher")


def main() -> None:
    d = Dispatcher()
    n = d.rebuild(read_log("dispatch_orders"), read_log("incidents"), time.time())
    log.info("rebuilt state: %d incidents already dispatched, %d confirmed and still waiting for a unit",
             n, len(d.waiting))

    def handle(t, ev):
        now = time.time()
        if t == "incidents":
            return d.on_incident(ev, now)
        if t == "ambulance_status":
            return d.on_ambulance(ev, now)
        if t == "hospital_status":
            d.on_hospital(ev)
        return []

    run_stage("dispatcher", ["incidents", "ambulance_status", "hospital_status"], handle,
              tick=lambda now: d.on_tick(now))
