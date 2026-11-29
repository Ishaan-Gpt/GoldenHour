# Demo video script (about 4:30 of the 5:00 limit)

Record the live control room on Condense at 1920×1080. Set `SIM_AUTO=false` on `ghsimulator` while
recording, so only your button presses cause events, then turn it back on. Say what is simulated.

| Time | On screen | Say |
|---|---|---|
| 0:00–0:15 | Intro: the streetlights switch on, then GOLDEN HOUR | "In 2023, seventy-seven thousand two-wheeler riders died on India's roads. When a rider goes down at night and nobody sees, who calls for help?" |
| 0:15–0:35 | The night map, riders moving, scoreboard | "Golden Hour watches rider telemetry as it streams on Condense, decides in seconds whether it's really a crash, and starts help moving. Everything you see is simulated: 24 riders in Bengaluru, 6 ambulances, 5 trauma centres." |
| 0:35–0:55 | Condense pipeline canvas: the 5 blocks and their topics | "It's five Condense apps from one repo: an input connector, three custom transforms, and this control room as an output connector with Expose HTTP." |
| 0:55–1:20 | Press **Pothole**: a card says "Checking", then "Let go" | "A pothole hits 4 or 5 g, as hard as a crash. The detector flags it on purpose. The verifier watches what happens next. The rider rode on, so it's let go. No ambulance." |
| 1:20–2:10 | Press **Crash**: gold ring on the map, phone "Are you OK? 12…", card turns red, ambulance route draws, three messages | "A real crash. The rider's phone asks 'Are you OK?'. No tap, still down after twelve seconds: confirmed. The dispatcher sends the nearest free ambulance, pre-alerts a level-1 trauma centre and texts the family. Twelve seconds from impact. And the golden-hour clock is running." |
| 2:10–2:30 | Press **Small fall, rider is fine**, the phone, the tap | "A small fall, the rider taps 'I'm OK'. Let go. Nobody wastes an ambulance." |
| 2:30–3:25 | Condense: restart `ghverifier` (or redeploy) while a crash is being checked; then the card still confirms once, one ambulance | "Now let's break it. I'm killing the verifier in Condense while a crash is being checked. It comes back, rebuilds what it knew from its own Kafka topic, and still sends exactly one ambulance. On our test broker we killed three stages with kill -9 during twenty events: ten crashes, ten ambulances, none lost, none doubled." |
| 3:25–3:55 | Click **Check every stage**: the drawer goes "All clear" | "Every stage, checked live: a real crash and a real pothole go through every Condense app, and each hop is ticked with its time." |
| 3:55–4:20 | Scoreboard; README results table | "Over twelve simulated hours: 792 of 792 crashes answered, and zero ambulances sent to a pothole. Honest limits: the sensors are simulated, and the thresholds still need real rider data." |
| 4:20–4:30 | The map, quiet roads | "Golden Hour. When a rider goes down, help is already moving." |
