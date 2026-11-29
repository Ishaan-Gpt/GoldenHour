"""One image, five Condense applications. MODE picks the role:

  simulator   input connector   (the simulated city)
  detector    custom transform  (impact detector)
  verifier    custom transform  (crash verifier)
  dispatcher  custom transform  (ambulance + hospital dispatch)
  dashboard   output connector  (live control-room map, Expose HTTP on PORT)
"""
import logging
import os
import sys

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(name)s %(levelname)s %(message)s", stream=sys.stdout)

MODES = {
    "simulator": "stages.simulator",
    "detector": "stages.detector",
    "verifier": "stages.verifier",
    "dispatcher": "stages.dispatcher",
    "dashboard": "stages.dashboard",
}

if __name__ == "__main__":
    mode = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("MODE", "")).lower()
    if mode not in MODES:
        sys.exit(f"set MODE to one of: {', '.join(MODES)}")
    __import__(MODES[mode], fromlist=["main"]).main()
