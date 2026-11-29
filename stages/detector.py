"""Condense custom TRANSFORM 1: rider_telemetry -> impact_candidates."""
from common.kafka_io import run_stage
from golden.detector import Detector


def main() -> None:
    d = Detector()

    def handle(t, ev):
        c = d.on_telemetry(ev)
        return [("impact_candidates", c["rider_id"], c)] if c else []

    run_stage("detector", ["rider_telemetry"], handle)
