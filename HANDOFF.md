# Live on Condense (29 Nov 2026, ~21:50 IST)

Control room: https://app.condense.io/a9bcf9ca-0f78-47d7-88eb-595450b668db
`scripts/selftest.py` against it: **PASS in 17.6 s** (crash -> AMB-02 at +12.9 s; pothole dismissed at +2.9 s).

| Running connector | Published app (image) | Type | Note |
|---|---|---|---|
| Golden Hour simulator | `ghsim:v1` | Input | `SIM_AUTO=false`: only buttons trigger events |
| Golden Hour detector | `ghdetector:v1` | Transform | |
| Golden Hour verifier | `ghverifier:v2` | Transform | v1 was published without ENVs |
| Golden Hour dispatch | `ghdispatcher:v2` | Transform | v1 without ENVs; old title still taken |
| Golden Hour control room | `ghcontrol:v1` | Output | Expose HTTPs, port 8080 |

Lessons from the deploy (worth keeping in `docs/DEPLOY.md`):
- Publish "Docker Image" is a **plain name** (e.g. `ghdetector`); Condense builds the Dockerfile and uses its own registry. A URL (ghcr.io/...) leaves the connector stuck in "Loading" with "No pods found".
- Import the ENVs **before** publishing; a version published without them crashes with "set MODE to one of ...". Fix = publish a new version.
- Published-app names and connector titles must be unique; reuse means picking a new name.
- The hackathon cluster only allows 2 partitions per topic, 30-minute retention. Code reads any partition count.
- Deploy order matters: if the simulator and verifier run long before the dispatcher, a backlog of confirmed crashes takes all 6 ambulances and inflates the median on the scoreboard until retention drops it.
- Logs viewer: raise the fetch window from 5 to 500 and press play.
- `.github/workflows/image.yml` also builds `ghcr.io/ishaan-gpt/goldenhour:v1`. Not used by Condense; safe to delete.

Leftover: published but unused apps `ghsimulator` (ghcr image) and `ghcontrolroom` (published as Input by mistake).

# Front-end handoff (29 Nov 2026, ~19:00 IST)

Moving from the cloud session to local mode. Deadline: tonight, 11:59 PM IST.

## State
- No front-end code changed yet. `static/index.html` (378 lines, Leaflet 1.9.4) is as committed in f75dc4b.
- Verified in the cloud: `local_demo.py` runs, the page has no console errors, and `selftest.py` passes (15 s).
- A crash renders end to end: the rider phone shows "Arjun, are you OK?" with an 8 s countdown, the card goes Checking -> Crash with the dial at 59:xx, AMB-01 is dispatched (4.7 km, about 10 min), the scoreboard shows 1/1 answered and a 12 s median, and the hospital, family and crew messages appear. A pothole is let go, with 0 ambulances sent.
- Possible glitch (not checked): in a 390 px full-page screenshot the sticky header appeared ghosted over the map. Check whether it shows in a normal phone view.

## What the page has (all of it must keep working)
1. Header: live dot, riders and free ambulances, "Check every stage" (self-test drawer), IST clock.
2. Map: rider loops, rider dots, ambulances, "(sample)" hospitals, red crash point, dashed ambulance-to-scene line.
3. Simulate buttons (7 kinds) along the bottom of the map.
4. Rider phone "Are you OK?" with I'm OK / Send help, which posts to `/api/respond`.
5. Scoreboard (4 tiles).
6. "Tonight" incident cards with the 60:00 dial and the evidence timeline.
7. "Messages sent" feed.
8. Pipeline rail: the five Condense apps with topic counts (the Condense shot for the video).
9. Self-test drawer.
10. Phone layout: everything stacked.

## Next: the 3D city (proposed; the user hasn't approved yet)
- three.js `three@0.170.0` from unpkg through an `<script type="importmap">`. Everything inline in `index.html`, no build step and no new routes.
- Replace only the map container. Every panel stays a normal HTML element over the canvas.
- Projection: local metres around the centroid of `/api/world` routes (equirectangular: x = (lon-lon0)*111320*cos(lat0), z = -(lat-lat0)*110540).
- City: generated low-rise instanced blocks around the six loops, asphalt roads along the routes, sodium lamp sprites (instanced) along the roads, fog or haze to `#0E0F11`.
- Live elements: amber rider beads moving smoothly between polls; ambulance vans with a strobe only when EN_ROUTE or TO_HOSPITAL; hospitals as taller lit blocks with a drawn cross and a "(sample)" label; a confirmed crash shows a red pulse, then the gold ring rises and becomes the 60:00 dial (the signature shot).
- Camera: a slow orbit when idle, then a glide to a newly CONFIRMED incident.
- Safety net: a 2D/3D toggle. Fall back to Leaflet automatically when WebGL is missing, and default to 2D under 700 px wide. The live page must never lose a feature if 3D runs late.
- Budget: about 2.5 to 3 h build, then screenshots and selftest, then commit `static/index.html` only. Leave the user time for the video.

## Checklist before each push
```
python scripts/local_demo.py --quiet-city --no-browser --port 8080
python scripts/selftest.py http://localhost:8080     # RESULT: PASS
# Playwright screenshots at 1440x900 and 390x844, during idle and after crash + pothole
git pull --rebase && git push origin HEAD:main
```
