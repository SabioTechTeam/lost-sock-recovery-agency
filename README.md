# Lost Sock Recovery Agency 🧦 — *Sock Rescue: 5 Minutes to School*

**One missing sock. Twelve production workflow primitives. A playable 12-level
3D family adventure before the school bus pulls away.**

Built for the Inngest × CodeTV **12 Days of [weird] Workflows** build-a-thon:
use all twelve Inngest primitives to do one simple thing — *find a missing sock
before school* — gamified into **Sock Rescue: 5 Minutes to School**, a
full-screen hardware depth-buffered WebGL 3D story game powered by Python 3.12 +
FastAPI + Inngest Python SDK 0.5.21. Fictional demo family only; no real names,
photos, or routines anywhere.

## How to Play (90-Second Judge Walkthrough)

It's 7:55 AM. You play as **Dad** in a 3D Sims-style cutaway home with four
fictional kids (**Maya**, **Leo**, **Sofia**, and **Noah**) and **Barnaby** the
puppy. Move Dad with **Arrow Keys / WASD** or **click glowing 3D circles** to
follow the golden footsteps on the floor:

- **Play Level 1 → Level 2 → … → Level 12** as one connected morning story
  (every level restarts a fresh **School Bus Countdown**, features a top-right
  live illustrated scene gadget like **Dad's Paper Notepad**, **Sofia's Laundry
  Grab Tracker**, **5-Sock Basket Counter**, or the **Family Chalkboard**, and
  hides a scene-matched 3D sock in the room that fits that level's takeaway).
- **Short on time?** Click **🗺️ All 12 Levels** at the top to jump directly
  into any level (`Level 1`–`Level 12`), and click **🔬 Judges** in the
  top-right header to open the live **Inngest Timeline Wiretap**, **12-Primitive
  Verification Badges**, and **Strategy Lab (A/B Eval Scoreboard)**.
- If Inngest is unreachable, the game says so plainly instead of faking runs —
  there is zero simulated fallback.

## Level-by-Level & Primitive Map

All workflow logic lives in `app/functions.py` and executes genuinely against
Inngest Dev Server locally or Inngest Cloud in production:

| Level / Day | Story Scene & Sock Hiding Spot | Primitive | Where in `app/functions.py` & What Fires Live |
|-------------|--------------------------------|-----------|-----------------------------------------------|
| **Level 1** | **Dad's Paper Checklist** *(Bedroom Floor)* — Dad scratches off Entryway & Laundry on his top-right notepad; Noah bumps Dad's coffee, and checked rooms stay saved. | **1 · Durable steps** | `case_intake`: `validate-case`, `profile-sock`, plan + score steps memoized via `ctx.step.run`. |
| **Level 2** | **Look at Leo's Shoes!** *(Entryway Backpack)* — Inspect Leo on the porch (wearing both socks!) to stop his false alarm right away, then rescue Maya's real missing sock. | **2 · Fail fast** | `case_intake` validation throws `NonRetriableError` (zero retries) + `on_failure=_intake_failure` fires once. |
| **Level 3** | **Sofia Digs Through the Pile** *(Under the Bunk Bed)* — Sofia pulls 3 wrong socks and matches the blue-gold stripe on grab #4 while Dad packs lunches uninterrupted. | **3 · Invoke** | `ctx.step.invoke("invoke-sock-matcher", function=sock_matcher)` retries 3× (`RetryAfterError(2s)`) with its own retry budget; intake never restarts. |
| **Level 4** | **The Latched Puppy Gate** *(Car Footwell)* — Kids wait calmly behind the closed 3D wooden puppy gate until Dad unlatches it, then fan out across the rooms with 3D magnifying glasses to spot the sock in the Carport. | **4 · Wait for event** | `wait-for-approval` (`sock/case.approved`, matched by `event.data.caseId == async.data.caseId`, 600s server timeout). |
| **Level 5** | **The Warm Clothes Dryer** *(Laundry Room)* — Check the dryer to start its top-left 15s countdown (*"Time Left to Take Out Dried Sock"*); wait for `00:00`, pull it open early, or take Barnaby's spare sock to cancel the timer. | **5 · Sleep + cancel** | `sleep-until-dryer-done` raced with `sock/dryer.done` (`ParallelMode.RACE`); `cancel=[sock/found, sock/case.cancelled]`. |
| **Level 6** | **Hallway Traffic Jam!** *(Under Noah's Bunk)* — Untangle all 4 kids into fair single-file turn lanes so each heads into a separate room and Noah peers Under the Bunk Bed to uncover his dinosaur sock. | **6 · Concurrency keys** | `room_search`: `concurrency=[{limit: 3}, {key: "event.data.kidId", limit: 1}]`. |
| **Level 7** | **Keep the House Tidy!** *(Car Footwell — Wave 2)* — Launch Wave 1 (first 4 rooms), tuck 2 wobbling 3D toy bins back neatly while gold velvet ropes hold Wave 2, then open the Carport! | **7 · Throttling** | `room_search`: `throttle={key: "event.data.familyId", limit: 4, period: 10s, burst: 4}`. |
| **Level 8** | **Four Kids Shouting at Once!** *(Bedroom Floor)* — Follow all 8 rapid changing guesses in an organized top-left shouting-bubbles feed and hold for 3 quiet seconds to lock in Maya's final answer. | **8 · Debounce** | `note_regenerator`: `debounce={key: "event.data.caseId", period: 3s, timeout: 15s}` collapses 8 rapid edits into 1 plan run. |
| **Level 9** | **Barnaby Sits on the Cushion!** *(Dog Bed)* — All 4 kids spread out to check the rooms at once; 5 rooms clear while Barnaby blocks Dog Nook, so Dad brings a treat and only Dog Nook retries. | **9 · Fan-out** | `ctx.step.send_event("fan-out-room-searches", …)` launches 6 independent runs; `dog-bed` retries solo. |
| **Level 10** | **The Bus Horn Honks!** *(Entryway Backpack)* — Complete 4 triage tasks: park Noah's Saturday soccer sock (`0`), queue Leo's gym sock (`+120`), activate Maya's `+300` VIP Bus Fast-Lane, check her Carport bag, and grab her Backpack sock! | **10 · Priority** | `room_search`: `priority={run: "urgency == 'leaving' ? 300 : 'school' ? 120 : 0"}`. |
| **Level 11** | **Five Socks Per Basket!** *(Laundry Room)* — Equip the 3D Golden Laundry Basket and physically walk around the house scooping 5 scattered sock piles (`5 + 5 + 5 + 5 + 4` = 24 socks) to uncover Noah's sock. | **11 · Batching** | `sightings_writer`: `batch_events={max_size: 5, timeout: 5s}` turns 24 events into 5 SQLite writes. |
| **Level 12** | **Onto the Yellow School Bus!** *(Dog Bed → Porch)* — Test Dad's *Laundry-First* vs Sofia's *Bedroom-First* plan on the Family Chalkboard, deliver Maya's sock to the bus, and tally the winner! | **12 · Agent evals** | `ctx.group.experiment("search-strategy")` + immediate `client.score_experiment(...)` + `@create_defer` outcome scorer (`outcome_recorder` idempotent fallback on cancelled parents). |

## Run Locally

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# Terminal 1 — FastAPI app (Dev Server mode)
INNGEST_DEV=1 .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000

# Terminal 2 — Inngest Dev Server, synced to the app
npx --yes inngest-cli@latest dev -u http://127.0.0.1:8000/api/inngest --no-discovery

# Open http://127.0.0.1:8000  (Dev Server UI: http://127.0.0.1:8288)
```

Verify end-to-end (drives a full 11-badge rescue + impossible fail-fast case through the live API):

```bash
.venv/bin/python scripts/smoke.py
.venv/bin/python tests/test_app.py
```

## Deploy

`Dockerfile` + `render.yaml` are included (Render free web service, live at
`https://lost-sock-recovery-agency.onrender.com`). Required env vars in
production:

- `INNGEST_EVENT_KEY` — Inngest Cloud event key
- `INNGEST_SIGNING_KEY` — Inngest Cloud signing key
- Leave `INNGEST_DEV` unset in production (Cloud mode).

After deploying, sync the app in Inngest Cloud to
`https://<your-host>/api/inngest`. State is SQLite (`SOCK_DB_PATH`, default
`lost-sock.db`), with deduped timeline writes across step replays.

## Architecture

- `app/functions.py` — the seven Inngest functions (`case-intake`,
  `sock-matcher`, `room-search`, `note-regenerator`, `sightings-writer`,
  deferred `outcome-scorer`, and `outcome-recorder`).
- `app/main.py` — FastAPI server: single-page 3D game UI, case/workflow API,
  and the Inngest serve endpoint at `/api/inngest`.
- `app/store.py` — SQLite state store (cases, deterministic/story hiding places,
  deduped timeline, batches, experiment scores).
- `app/static/index.html` — zero-dependency vanilla WebGL + SVG 3D game
  (*Sock Rescue: 5 Minutes to School*), 12-level story engine, top-right
  illustrated scene props, synthesized WebAudio SFX (muted by default), and
  Judge Inspector drawer. No build step, no frameworks, no external CDNs.
- `scripts/smoke.py` & `tests/test_app.py` — live E2E workflow verification and
  unit checks.

## Submission Pitch (~100 words)

> *Sock Rescue: 5 Minutes to School* turns the Lost Sock Recovery Agency into a
> playable 12-level 3D family adventure powered by all twelve Inngest
> primitives. Across twelve connected morning scenes before the school bus
> leaves, Dad uses a paper checklist backed by durable steps, catches false
> alarms with fail-fast, relies on an invoked sock-matcher with isolated
> retries, unlatches a puppy gate via waitForEvent, races a dryer sleep, lines
> up kids with concurrency keys and throttling, debounces shouted clues, fans
> out room searches, prioritizes honking-bus emergencies, batches 24 loose socks
> five per basket, and scores search strategies with Agent Evals.
