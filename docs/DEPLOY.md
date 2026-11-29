# Deploy Golden Hour on Condense

About 45 minutes. One repository, one Dockerfile, five Condense applications. The `MODE`
environment variable decides what each one is.

Condense's screens change between versions. If a button below has a slightly different name in
your workspace, the step is still the same. Where these steps rely on other teams' notes
rather than Condense's docs, they say so.

---

## 0. Before you start (5 min)

1. Sign in to Condense and open **your team's workspace**.
2. Check your role: you need **Admin** or **Maintainer** to *publish* applications and to deploy.
   A Developer can build but cannot publish.
3. In the **Kafka management portal**, write down (never paste these into chat or commit them):
   - the **bootstrap server** (`host:port`)
   - your **username** (usually your team name) and **password** (posted in your team's Discord thread)
   - the **SASL mechanism** (SCRAM-SHA-512 or SCRAM-SHA-256) and security protocol (`SASL_PLAINTEXT` on the hackathon cluster, per other teams' notes)
   - your **team prefix**. The ACL only allows names that start with it, for example `byterunners_`.
     Below it is written `<team>_`.

## 1. Create the 10 topics (5 min)

In the Kafka portal, create these, each with your prefix in front:

| Topic | Partitions | What flows on it |
|---|---|---|
| `<team>_rider_telemetry` | 3 | one reading per rider per second |
| `<team>_impact_candidates` | 1 | possible crashes (detector → verifier) |
| `<team>_incidents` | 1 | SUSPECTED / CONFIRMED / DISMISSED decisions |
| `<team>_ambulance_status` | 1 | ambulance positions and states |
| `<team>_hospital_status` | 1 | trauma beds free |
| `<team>_dispatch_orders` | 1 | one order per confirmed crash |
| `<team>_notifications` | 1 | crew, hospital pre-alert, family SMS |
| `<team>_rider_responses` | 1 | "I'm OK" / "Send help" |
| `<team>_sim_truth` | 1 | ground truth for the scoreboard (simulator only) |
| `<team>_sim_commands` | 1 | demo buttons and self-test |

Default retention is fine. Consumer groups (`<team>_goldenhour_detector`, …) are created by the apps.

## 2. Create the 5 applications (20 min)

For **each row** of this table: **Applications → Create Application**.

| Application name | Publish as | `MODE` |
|---|---|---|
| `ghsimulator` | **Input Connector** | `simulator` |
| `ghdetector` | **Transform** | `detector` |
| `ghverifier` | **Transform** | `verifier` |
| `ghdispatcher` | **Transform** | `dispatcher` |
| `ghcontrolroom` | **Output Connector** | `dashboard` |

Application names: lowercase letters only, 3–63 characters (Condense's rule).

For each one:
1. **Version control:** connect GitHub, repository `Ishaan-Gpt/goldenhour`, branch `main`.
2. Name, type (table above), version `v1`. Then **Develop Application** to open the IDE.
3. **ENVs panel:** add every variable in section 3. Make `KAFKA_PASSWORD` the **Password** (masked) type.
4. `ghcontrolroom` only: turn on **Expose HTTP(s) server**, port **8080**.
5. **Commit** in the IDE if it asks. Then **Build Application**: image name the same as the app (e.g. `ghdetector`), tag `v1`.
   Watch the build logs. The image installs its only dependency from `vendor/` with **no network**,
   so the PyPI block on Condense build machines doesn't matter.
6. **Publish Application** as the type in the table.

Tip: create and build `ghsimulator` first, all the way, so any problem shows up once rather than five times.

## 3. Environment variables (every app)

| Variable | Value | Notes |
|---|---|---|
| `MODE` | from the table above | picks the role |
| `TOPIC_PREFIX` | `<team>_` | include the trailing `_` |
| `KAFKA_BOOTSTRAP_SERVERS` | `host:port` from the portal | comma-separate several |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | or what the portal shows (`SASL_SSL`) |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | or `SCRAM-SHA-256`: must match the portal |
| `KAFKA_USERNAME` | your Kafka username | |
| `KAFKA_PASSWORD` | your Kafka password | **Password type**, never committed |

Optional:

| Variable | Default | App |
|---|---|---|
| `PORT` | `8080` | ghcontrolroom |
| `SIM_SCENARIO_EVERY_S` | `20` | ghsimulator: average seconds between random events |
| `SIM_AUTO` | `true` | ghsimulator: `false` = only the buttons trigger events (good for recording) |
| `SIM_AMBULANCE_TIME_SCALE` | `10` | ghsimulator: ambulances drive 10x real speed (labelled in the UI) |
| `SIM_RIDERS` | `24` | ghsimulator |
| `LOG_LEVEL` | `INFO` | all |

## 4. Put them on the pipeline (10 min)

**Pipeline → add each block**, in this order, so each block's input matches the previous block's
output. If the deploy panel asks for input or output topics, use these. The canvas draws the links
from them; the apps themselves read the topic names from `TOPIC_PREFIX`.

| Order | Block | Add as | Input topic(s) | Output topic(s) |
|---|---|---|---|---|
| 1 | `ghsimulator` | Connectors → Custom → Input | `dispatch_orders`, `sim_commands` | `rider_telemetry`, `ambulance_status`, `hospital_status`, `sim_truth` |
| 2 | `ghdetector` | Add Transform → Custom | `rider_telemetry` | `impact_candidates` |
| 3 | `ghverifier` | Add Transform → Custom | `impact_candidates`, `rider_telemetry`, `rider_responses` | `incidents` |
| 4 | `ghdispatcher` | Add Transform → Custom | `incidents`, `ambulance_status`, `hospital_status` | `dispatch_orders`, `notifications` |
| 5 | `ghcontrolroom` | Connectors → Custom → Output | all 10 | `sim_commands`, `rider_responses` |

All with the `<team>_` prefix. That's **5 blocks**, well under the 10-connector limit.

Optional, but it scores points in the demo: on each block set **runtime alerts** for **Consumer Lag**
(e.g. > 500 for 30 s), **Consumer Group Health** and **CrashLoopBackOff**.

## 5. Check it works (5 min)

1. Open `ghcontrolroom`'s exposed URL. Within about 20 s the map shows 24 riders, 6 ambulances
   and 5 hospitals, and the top bar says **LIVE**.
2. Run the self-test from any computer with Python 3 (no Kafka credentials needed):
   ```
   python scripts/selftest.py https://<your-control-room-url>
   ```
   Or in a browser: `POST /api/selftest`, then open `/api/selftest`.
   **PASS** means a real crash went through every app on Condense and got an ambulance, and a real
   pothole went through and was correctly dismissed. Each step names the app that handled it.
3. Press **Crash** on the map. In about 12 s the incident turns red, an ambulance starts driving and
   three messages appear.
4. **Failure demo:** in Condense, restart (or redeploy) `ghverifier` while a crash is being
   checked. When it comes back it rebuilds from the `incidents` topic and still confirms the
   crash, exactly once.

## 6. If something fails

| Symptom | Look at | Likely cause |
|---|---|---|
| Build fails at `pip install` | build logs | something tried to reach PyPI: the Dockerfile installs only `vendor/*.whl` with `--no-index`; check `vendor/` is in the repo |
| App restarts, logs show `missing required environment variable` | the app's ENVs | a variable from section 3 is missing |
| `SaslAuthenticationFailed` / authentication error | ENVs | wrong password, or SCRAM-SHA-256 vs 512 mismatch |
| `TopicAuthorizationFailed` / `GroupAuthorizationFailed` | `TOPIC_PREFIX` | prefix doesn't match the ACL (check the trailing `_`) or the topic wasn't created |
| Map stays empty, top bar not LIVE | `ghsimulator` logs | simulator not running or not producing |
| Self-test fails at a step | the app named on that line | open its logs; it logs `in=… out=… bad=…` every 10 s |
| Ambulances never move | `ghsimulator` | it must also read `dispatch_orders` |
| Control room page loads but says "reconnecting" | `ghcontrolroom` | Expose HTTP is off, or port isn't 8080 |

Fallback while you fix a deploy: `scripts/run_local.sh` runs the same five apps on your laptop
against the Condense Kafka, so you can keep testing. The submission must run on Condense.
