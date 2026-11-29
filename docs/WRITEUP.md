# Golden Hour: write-up

## The problem
In 2023, **77,539 two-wheeler riders died on India's roads, about 45% of all road deaths**
(MoRTH, *Road Accidents in India 2023*, as reported by PTI). Many of these crashes happen at night, on
the way home, or to a delivery rider alone on a quiet stretch. The first hour after a serious injury
decides a great deal, and the clock often starts late: someone has to notice, stop and call 108.

**Target user:** the control room of an ambulance network or a delivery fleet, on behalf of the rider
and the rider's family.

**The promise:** the moment a rider goes down, help starts moving, without waiting for a bystander,
and without sending ambulances to every pothole.

## The solution
Golden Hour is a real-time pipeline on Condense with three decisions in a row:
1. **Is this a possible crash?** The impact detector casts a wide net: ≥ 3 g, the bike going down past
   60°, or a sliding speed drop.
2. **Is it really a crash?** The crash verifier watches the next 12 seconds. A rider who rides on, a
   parked bike, or an "I'm OK" tap is let go. Someone still down, a phone that dies, or "Send help"
   is confirmed. Every decision is written down with its evidence.
3. **Who should go, and where to?** The dispatcher sends the nearest free ambulance, picks a trauma
   centre with a bed at the right level, pre-alerts it and texts the family. It never sends two
   ambulances for one rider.

The live control room shows it all on a night map of Bengaluru. Each open incident carries a 60:00
golden-hour dial, the rider's phone asks "Are you OK?", and a pipeline rail shows each event
travelling through the Condense stages.

## How we used Condense
- **Five Condense applications** built from one Git repository and one Dockerfile:
  - an input connector (the simulated city)
  - three custom transforms (detector, verifier, dispatcher)
  - an output connector with **Expose HTTP**, which hosts the control room on Condense itself
- **Ten team-prefixed topics** on Condense's managed Kafka, wired as a pipeline on the canvas, well
  under the 10-connector limit.
- **Real-time and stateful.** The verifier joins three streams and keeps a per-rider 12-second window.
  The dispatcher joins incidents with live ambulance positions and hospital beds.
- **Built for a shared cluster:**
  - SASL/SCRAM
  - prefix-only ACLs
  - reconnect backoff
  - at-least-once delivery, committing only after outputs are acknowledged
  - each stage rebuilds its state from its own topics after a restart, so a redeploy or crash
    never loses a patient or doubles an ambulance
- **Works with Condense's build machines.** They can't reach PyPI, so the only dependency is
  installed offline from `vendor/`.
- **Verifiable from the browser.** "Check every stage" fires a real crash and a real pothole through
  the live pipeline and names the Condense app responsible for each hop.

## Tech stack
- **Language:** Python 3.12, standard library plus kafka-python, vendored.
- **Platform:** Condense Applications (browser IDE, Git, Docker build, publish), pipeline canvas,
  managed Kafka, Expose HTTP.
- **Front end:** plain HTML/CSS/JS with Leaflet and OpenStreetMap tiles; fonts are Archivo and
  IBM Plex Mono.
- **Testing:** unittest, an offline benchmark, a chaos test against Apache Kafka 3.8 (KRaft), and a
  live self-test endpoint.

## Results
| Measure | Result |
|---|---|
| Real crashes answered (benchmark: 12 simulated hours, 1.04 M readings, 3 seeds) | **792 / 792** |
| Ambulances sent to potholes, speed breakers, parked bikes or OK riders | **0 / 1,411** |
| Impact to ambulance, median | **12 s** (the "I'm OK" window, by design) |
| Chaos test: SIGKILL of verifier, dispatcher, detector during a 20-event wave | **10/10** crashes, exactly one ambulance each; 0 lost; 0 false |
| Unit tests | 15 passing |

## Challenges
- **The pipeline's guarantees, not the rules, were the hard part.** Building the benchmark, the
  chaos test and the self-test exposed six real bugs, all fixed with tests:
  - a debounce hid a crash right after a pothole
  - a pothole's open check swallowed the crash that followed
  - after a restart, the detector skipped a dying phone's only reading
  - the dispatcher's waiting queue vanished when it crashed
  - a duplicate-ambulance guard blocked a genuinely new crash
  - ambulances stayed reserved forever after the simulator redeployed
- **Condense's build machines can't reach PyPI**, so we vendored a pure-Python Kafka client.
- **The shared cluster's ACL** meant every topic and consumer group, including temporary ones, had to
  carry the team prefix.

## Limitations
- The sensors are simulated. Thresholds are rules of thumb tested only against our simulator, so
  field calibration on real rider data would come first.
- We model a per-second peak acceleration, not a 100 Hz raw signal.
- ETAs use straight-line distance × 1.4 at 28 km/h, not road routing or traffic.
- No real person or service is contacted. Notifications are events on a topic.
- While a stage is down, decisions wait. The worst case in the chaos run was 85 s instead of 12 s,
  with nothing lost.

## Next steps
- Calibrate on real rider data. Plug a real device input (AIS-140 trackers or a rider app) into the
  same `rider_telemetry` topic.
- Condense runtime alerts (consumer lag, CrashLoopBackOff) on every stage. A Vapr Testing Agent run.
  Operating the pipeline through Condense MCP.
- Live road routing for ETAs. Voice check-in with the rider in Kannada, Hindi or English.
- A learned model in shadow mode next to the rules, adopted only where it measurably beats them.
