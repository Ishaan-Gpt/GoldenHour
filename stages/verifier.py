"""Condense custom TRANSFORM 2: impact_candidates + rider_telemetry + rider_responses -> incidents."""
import logging
import time

from common.kafka_io import read_log, run_stage
from golden.verifier import Verifier

log = logging.getLogger("verifier")


def main() -> None:
    v = Verifier()
    reopened = v.rebuild(read_log("incidents"), time.time())
    log.info("rebuilt state from incidents log: %d closed, %d re-opened", len(v.closed), reopened)

    def wrap(events):
        return [("incidents", e["rider_id"], e) for e in events]

    def handle(t, ev):
        now = time.time()
        if t == "impact_candidates":
            return wrap(v.on_candidate(ev, now))
        if t == "rider_telemetry":
            return wrap(v.on_telemetry(ev, now))
        if t == "rider_responses":
            return wrap(v.on_response(ev, now))
        return []

    run_stage("verifier", ["impact_candidates", "rider_telemetry", "rider_responses"], handle,
              tick=lambda now: wrap(v.on_tick(now)))
