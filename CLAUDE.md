# Golden Hour

Configure 2026 hackathon entry (Zeliot / Condense x Bosch MPS). Deadline: **Sun 29 Nov 2026, 11:59 PM IST**.

A two-wheeler crash is detected, verified, and turned into an ambulance, a trauma centre and a family message in about 12 s. It runs as a live pipeline on Condense (managed Kafka). All data is simulated: 24 riders on six Bengaluru loops, 6 ambulances and 5 "(sample)" trauma centres.

Read `README.md` and `docs/WRITEUP.md` first. `HANDOFF.md` holds the current state of the front-end work.

## Layout
- One repo runs five apps. The `MODE` env var picks the role: `simulator`, `detector`, `verifier`, `dispatcher`, `dashboard`.
- `stages/`: one file per app. `stages/dashboard.py` is the control room, served over HTTP on port 8080 (Condense "Expose HTTP").
- `common/`: shared code, including the Kafka I/O and the in-memory bus.
- `static/index.html`: the whole front end, a single file with no build step.
- `scripts/local_demo.py`: the whole pipeline on one machine, with no Kafka and no installs.
- `scripts/selftest.py`: an end-to-end check against a running control room.
- `docs/`: write-up, deploy guide, demo script, declarations, architecture diagram.

## Run locally (no Kafka, no installs)
```
python scripts/local_demo.py --quiet-city --no-browser --port 8080
curl -XPOST localhost:8080/api/command -d '{"kind":"crash"}'
python scripts/selftest.py http://localhost:8080   # must print RESULT: PASS
```
Command kinds: `crash`, `slide`, `crash_silent`, `pothole`, `speed_breaker`, `parked_drop`, `fall_ok`.

## Rules
- Two sessions share this repo. **The front-end session touches only `static/`** (and screenshots in `docs/`). The backend session owns everything else.
- `dashboard.py` serves only `static/index.html` at `/`. Any extra static file needs a backend route, so inline the code or load it from a CDN instead.
- No build step inside Condense's Docker build: PyPI is blocked there and npm is unverified. If you bundle, commit the built output.
- Pin exact CDN versions (`leaflet@1.9.4`, `three@0.170.0`).
- `git pull --rebase` before every push to `main`. Never commit secrets.
- After any front-end change: `selftest.py` must PASS. Take Playwright screenshots at 1440x900 and 390x844 and look at them. Check for console errors.

## API contract (the front end depends on it)
- `GET /api/state` (polled every 1 s): `now`, `last_event_age_s`, `riders[]`, `ambulances[]` (state `AVAILABLE|EN_ROUTE|AT_SCENE|TO_HOSPITAL`), `hospitals[]`, `incidents[]` (status `SUSPECTED|CONFIRMED|DISMISSED`, `evidence[]`, `severity`, `peak_g`, ...), `orders{incident_id: {...}}`, `notifications[]`, `counts{}`, `rates_per_s{}`, `scoreboard{}`.
- `GET /api/world`: `{routes, riders, ambulance_time_scale}`.
- `POST /api/command {kind}`: the simulate buttons.
- `POST /api/respond {rider_id, response: "ok"|"help"}`: the rider's phone.
- `POST /api/selftest` returns `{id}`; poll `GET /api/selftest?id=` for the trace. `GET /api/health`.

## Design: "Bengaluru after dark, under sodium lamps; time is the patient"
Source: the ishaan-ui skill (https://github.com/Ishaan-Gpt/ishaan-ui, `SKILL.md` and `references/taste.md`).
- Colours: asphalt `#0E0F11`, night ink `#16181C`, sodium amber `#F2A93B`. Emergency red `#E5484D` is reserved for confirmed crashes.
- Type: Archivo (variable width) and IBM Plex Mono.
- Signature: a gold ring at the impact point becomes the incident's 60:00 golden-hour dial.
- No emoji, no eyebrow labels, no icon libraries (draw icons yourself), subtle purposeful motion, honest "simulated" labels.
