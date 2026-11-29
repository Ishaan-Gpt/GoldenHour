# Golden Hour

**When a rider goes down and nobody sees, who calls for help?**

Golden Hour watches two-wheeler telemetry as it streams. It tells a crash apart from a pothole, a
speed breaker or a parked bike knocked over. If the rider is still down 12 seconds later and hasn't
tapped "I'm OK", it sends the nearest free ambulance, warns the right trauma centre and texts the
family. Every step runs as a live pipeline on [Condense](https://www.condense.io).

Built for **Configure 2026** (Zeliot × Bosch Mobility Platforms & Solutions). All data is simulated.

| | |
|---|---|
| **The numbers** | Real crashes answered: **792 of 792**. Ambulances sent to a pothole, speed breaker, parked bike or OK rider: **0 of 1,411**. Impact to ambulance, median: **12 s** (by design: the rider's "I'm OK" window). |
| **Under failure** | Three stages `kill -9`'d mid-wave on a real Kafka: **10 of 10** crashes still got exactly **one** ambulance, **0** lost, **0** doubled. |
| **Demo video** | `[link: add after recording]` |
| **Live control room** | https://app.condense.io/b9adb686-b4cd-49ab-99d9-d32c1e38614a/ (no login; keep the trailing slash) |
| **For the jury** | Open the link: a live 3D Bengaluru runs on the Condense pipeline. Press **Crash**: the rider falls, the 12 s check runs, and the camera follows the dispatched ambulance along its red route (shown sped up, labelled). Press **Pothole**: it is flagged, then let go, no ambulance. **Incidents** shows each decision with its evidence and the messages sent; **Pipeline → Check every stage** sends a real crash and pothole through all five Condense apps and names each hop; **Results** shows the scoreboard. Or run `python scripts/selftest.py <link>` (PASS in ~15 s). All data is simulated. |
| **Write-up** | [docs/WRITEUP.md](docs/WRITEUP.md) · **Deploy guide** [docs/DEPLOY.md](docs/DEPLOY.md) · **Declarations** [docs/DECLARATIONS.md](docs/DECLARATIONS.md) |

![Architecture](docs/architecture.svg)

![The pipeline on the Condense canvas](docs/condense-pipeline.png)

## How it uses Condense

Five Condense applications, built from this one repository and one Dockerfile. The `MODE`
variable sets each one's role. Ten Kafka topics on Condense's managed cluster, all team-prefixed.

| What a rider needs | Condense piece | Where to see it |
|---|---|---|
| Their phone or tracker streaming speed, impact and lean every second | **Input connector** (`ghsimulator`, custom app) → `rider_telemetry` | pipeline canvas, block 1 |
| A hard knock looked at within milliseconds, without missing one | **Custom transform** `ghdetector` (`rider_telemetry` → `impact_candidates`) | block 2, `golden/detector.py` |
| A pothole never pulling an ambulance off the road | **Custom transform** `ghverifier`, stateful over a 12 s window, joining three streams | block 3, `golden/verifier.py` |
| The nearest free ambulance and the right trauma bed, exactly once | **Custom transform** `ghdispatcher`, joining incidents, ambulances and beds | block 4, `golden/dispatcher.py` |
| The control room, the rider's phone and a self-test, live on the web | **Output connector with Expose HTTP** (`ghcontrolroom`) | its public URL |
| No lost patient when a stage crashes or redeploys | Kafka consumer groups, committed offsets, at-least-once delivery, state rebuilt from the stage's own topics | `common/kafka_io.py`, `scripts/chaos_test.py` |
| One team's data kept to itself on a shared cluster | Condense ACLs: every topic and consumer group starts with `TOPIC_PREFIX` | `docs/DEPLOY.md` §1 |
| Builds that work behind Condense's no-PyPI build machines | Applications → Build from the repo's Dockerfile, dependency installed from `vendor/` offline | `Dockerfile` |
| Proof that every block works, from a browser | `POST /api/selftest`: a real crash and a real pothole traced hop by hop, naming the app for each step | "Check every stage" button, `scripts/selftest.py` |

## How a crash is decided

1. **Impact detector (wide net).** It flags a reading of **3 g** or more, a bike that goes from upright
   to **60°** or more, or a **15 km/h** drop while leaning (a low-side slide). Potholes trip it too,
   on purpose: this stage must never miss a fall.
2. **Crash verifier (precision).** Each candidate becomes SUSPECTED and the rider's phone asks
   "Are you OK?". For 12 seconds it watches what happens next:

   | What it sees next | Decision |
   |---|---|
   | Rider riding on, upright | **Let go** |
   | Ignition was off | **Let go** (parked bike) |
   | Rider taps "I'm OK" | **Let go** |
   | Still down at 12 s | **Crash** |
   | Phone silent for 8 s | **Crash** |
   | Rider taps "Send help" | **Crash** |
   | Unsettled after 36 s | **Crash** (fails safe towards help) |

   Every decision carries its evidence, e.g. "impact 6.7 g · bike went down (80°) · rider still down 12 s after impact".
3. **Dispatcher.** For each confirmed crash it picks the nearest free ambulance and the nearest trauma
   centre with a bed at the right level (critical → level 1). It sends the crew order, a hospital
   pre-alert and a family SMS. If no unit is free, it queues the crash and sends the first ambulance
   that frees up. A rider never gets a second ambulance while one is on its way.

The rules are plain, tested code. No model decides who gets an ambulance.

## See it on your own computer in 1 minute (no Kafka, no installs)

```
python scripts/local_demo.py --quiet-city
```

This opens the control room at http://localhost:8080 and runs the same stage code as the five
Condense apps, with an in-memory bus standing in for Kafka. The terminal prints every message as it
moves between stages: the impact reading, the detector's flag, the verifier's SUSPECTED and then
CONFIRMED or DISMISSED with its reason, the dispatch order, and the three messages. Add
`--watch R07` to follow one rider's readings. Drop `--quiet-city` for random events about every 20 s.

## Run it in 10 minutes with Kafka (no Condense needed)

Needs Python 3.10+ and any Kafka (for example Apache Kafka 3.8 in KRaft mode on `localhost:9092`).

```
pip install --no-index vendor/*.whl
TOPIC_PREFIX=demo_ python scripts/create_topics.py
TOPIC_PREFIX=demo_ scripts/run_local.sh          # starts all five apps; control room on http://localhost:8080
python scripts/selftest.py http://localhost:8080 # PASS = a crash got an ambulance and a pothole was let go
```

On Condense: follow **[docs/DEPLOY.md](docs/DEPLOY.md)**: 10 topics, 5 applications, 5 blocks on the
pipeline, then the same self-test against the live URL.

## Tests and evidence

| Command | What it proves |
|---|---|
| `python -m unittest discover -s tests` | 15 tests: detection, verification, dispatch, replay safety, restart recovery |
| `python bench/benchmark.py 4 7` | the same code on simulated time against the simulator's ground truth (4 h of a 24-rider city per seed; the headline numbers are seeds 7, 21 and 99) |
| `python scripts/chaos_test.py` | kills the verifier, dispatcher and detector with SIGKILL during a wave of 20 events on a real Kafka, then audits every topic (`bench/chaos_result.json`) |
| `python scripts/selftest.py <url>` | the live pipeline, end to end, hop by hop |

Building these tests found real bugs, all fixed and now covered by tests:
- a debounce that hid a crash right after a pothole
- a pothole's open check swallowing a crash that followed it
- the detector missing a dead phone's only reading after a restart
- the dispatcher's waiting queue lost when it crashed
- a "one ambulance per rider" guard that blocked a genuinely new crash
- ambulances held forever after the simulator redeployed

## Configuration

Set on every app in Condense's ENVs panel. Full table and optional settings are in [docs/DEPLOY.md](docs/DEPLOY.md#3-environment-variables-every-app).

`MODE` · `TOPIC_PREFIX` · `KAFKA_BOOTSTRAP_SERVERS` · `KAFKA_SECURITY_PROTOCOL` · `KAFKA_SASL_MECHANISM` · `KAFKA_USERNAME` · `KAFKA_PASSWORD` (Password type, never committed)

## The data generator

`golden/sim.py` (run as the `ghsimulator` input connector) simulates:
- **24 riders** on six real Bengaluru loops at 24–46 km/h, one reading per second, with noise and everyday 1.4–2.3 g bumps
- **6 ambulances**, and **5 trauma centres** labelled "(sample)"

About every 20 s it plays one event:
- crash
- slide
- crash with the phone dying
- pothole
- speed breaker
- parked bike knocked over
- small fall with "I'm OK"

It writes the ground truth to `sim_truth`, which only the scoreboard reads. Ambulances drive at 10× real speed so a demo doesn't take 20 minutes; the UI says so.

## Limits (honest)

- **Simulated sensors.** The thresholds (3 g, 60°, 12 s, 8 s) are rules of thumb tested against our own
  simulator, not against real crash recordings. Real rider data will be messier, so field
  calibration would come first.
- **Per-second peak, not raw signal.** Real crash-detection hardware samples motion at 100+ Hz and
  sends a peak. We model that per-second peak.
- **Estimated distances.** ETAs use straight-line distance × 1.4 at 28 km/h, not live road routing or traffic.
- **Nothing real is contacted.** Messages to families, hospitals and crews are events on a topic.
- **Slower under failure.** While a stage is down, decisions wait: in the chaos run, crashes landing
  during an outage took up to 85 s instead of 12 s. None were lost.

## Repository

```
golden/      detection, verification, dispatch, the simulated city (pure logic, no Kafka)
stages/      the five Condense apps (simulator, detector, verifier, dispatcher, dashboard)
common/      Kafka plumbing: env config, SASL/SCRAM, team prefix, at-least-once, state rebuild
static/      the control room page
scripts/     create_topics, run_local, chaos_test, selftest
bench/       offline benchmark and chaos results
tests/       unit tests
docs/        architecture, deploy guide, write-up, declarations, demo script
vendor/      kafka-python wheel (Apache-2.0), installed offline
```

MIT License. See [docs/DECLARATIONS.md](docs/DECLARATIONS.md) for reused code, assets and AI tools.
