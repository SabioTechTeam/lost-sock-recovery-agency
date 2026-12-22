# Lost Sock Recovery Agency 🧦

**One missing sock. Twelve production workflow primitives. A full operations
department deployed before school.**

Built for the Inngest × CodeTV **12 Days of [weird] Workflows** build-a-thon:
use all twelve primitives to do one simple thing — *find one missing sock
before school* — the gloriously overengineered way. Python + FastAPI +
Inngest Python SDK 0.5.21. Fictional demo family only; no real names,
photos, or routines anywhere.

## The 90-second judge demo

1. Open a case (sock description, fictional kid, urgency).
2. Mash **“Mash note edits ×8”** — debounce collapses them into one plan regen.
3. **Approve search** — the run was durably waiting for exactly that event.
4. It sleeps until the dryer finishes (demo ≈8s, or hit **Dryer done**).
5. Room searches fan out across the house map, one lane per kid, throttled,
   urgent socks first. The dog-bed search fails once and retries alone.
6. **Burst 24 sightings** — batching turns them into writes of 5 + 5 + 5 + 5 + 4.
7. The sock is found, the outcome is scored against the search-strategy
   experiment (laundry-first vs room-first), and the scoreboard moves.
8. **File impossible case** to watch fail-fast reject it with zero retries.
   **Dog has it** mid-wait cancels the in-flight run.

Primitive badges on the board light up from real Inngest function runs. If
Inngest is unreachable, the page says so plainly instead of faking success.

## Run locally

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# Terminal 1 — app (Dev Server mode)
INNGEST_DEV=1 .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000

# Terminal 2 — Inngest Dev Server, synced to the app
npx --yes inngest-cli@latest dev -u http://127.0.0.1:8000/api/inngest --no-discovery

# Open http://127.0.0.1:8000  (Dev Server UI: http://127.0.0.1:8288)
```

Verify end-to-end (drives a full case + an impossible case through the API):

```bash
.venv/bin/python scripts/smoke.py
.venv/bin/python tests/test_app.py
```

## Deploy

`Dockerfile` + `render.yaml` are included (Render free web service). Any
Docker host works. Required env vars in production:

- `INNGEST_EVENT_KEY` — Inngest Cloud event key
- `INNGEST_SIGNING_KEY` — Inngest Cloud signing key
- Leave `INNGEST_DEV` unset in production (Cloud mode).

After deploying, sync the app in Inngest Cloud to
`https://<your-host>/api/inngest`. State is SQLite (`SOCK_DB_PATH`, default
`lost-sock.db`) — fine for a demo; it resets on redeploy on ephemeral hosts.

## Primitive-by-primitive map

All in `app/functions.py` unless noted. Verified live against the local
Inngest Dev Server (see `scripts/smoke.py`).

| # | Primitive | Where | What it does here |
|---|-----------|-------|-------------------|
| 1 | Durable steps | `case_intake`: `validate-case`, `profile-sock`, plan + score steps | Each intake stage is its own memoized `step.run`; a later failure never re-runs earlier steps. |
| 2 | Fail fast | `case_intake` validation + `on_failure=_intake_failure` | No description / impossible deadline / sock already on foot → `NonRetriableError`, parent notified once via `on_failure`, zero retries. Flaky services use `RetryAfterError(2s)` so demo retries stay snappy. |
| 3 | Invoke | `ctx.step.invoke("invoke-sock-matcher", function=sock_matcher)` | Sock-matcher child function has its own retry budget (10); it fails 3 times, succeeds on attempt 4, intake never restarts. |
| 4 | Wait for event | `wait-for-approval` (`sock/case.approved`, matched by `caseId`) | Search cannot launch until a parent approves; timeout expires the case safely. Wrong-case approvals can't release it. |
| 5 | Sleep + cancel | `sleep-until-dryer-done` raced with `sock/dryer.done`; `cancel=[sock/found, sock/case.cancelled]` on intake | Sleeps until the dryer finishes, wakes early on the event, and a sock-found event cancels the run mid-sleep/mid-wait. |
| 6 | Concurrency keys | `room_search`: `concurrency=[{limit:3}, {key:"event.data.kidId", limit:1}]` | Total search capacity 3, one lane per kid — one kid's sock emergency can't starve another's. |
| 7 | Throttling | `room_search`: `throttle={key:"event.data.familyId", limit:4, period:10s}` | Room-search starts pace out per family instead of hammering the house. |
| 8 | Debounce | `note_regenerator`: `debounce={key:"event.data.caseId", period:3s, timeout:15s}` | Eight rapid note edits regenerate the plan once, with the latest note. |
| 9 | Fan-out | `ctx.step.send_event("fan-out-room-searches", …)` | One event/run per room (laundry, bedroom, under-bed, dog-bed, car, backpack). The dog-bed retry never re-searches other rooms; nobody finds the sock twice. |
| 10 | Priority | `room_search`: `priority={run:"urgency == 'leaving' ? 300 : 'school' ? 120 : 0"}` | Leaving-in-5-minutes and school socks jump queued gym socks. |
| 11 | Batching | `sightings_writer`: `batch_events={max_size:5, timeout:5s}` | A 24-sighting burst becomes five analytics writes (5+5+5+5+4); Inngest Cloud caps batch size at 5 on this plan. |
| 12 | Agent evals | `ctx.group.experiment("search-strategy", laundryfirst vs roomfirst)` + immediate `plan-quality` score + `create_defer` outcome scorer | Native experimental Python SDK APIs: replay-stable bucket assignment, `client.score_experiment(...)` for the immediate score, and a deferred scorer that waits for the real found/not-found outcome and credits the variant. Native score writes returned `ok` against the local Dev Server in verification. |

**One honest adaptation:** a *cancelled* intake run cannot schedule deferred
work, so when “sock found” cancels intake mid-wait, a plain
`outcome-recorder` function records the same outcome score. Scoring is
idempotent per case, so the deferred scorer and the recorder can never
double-count. Everything else is the native primitive.

## Architecture

- `app/functions.py` — the seven Inngest functions (intake, matcher,
  room-search, note-regenerator, sightings-writer, deferred outcome-scorer,
  outcome-recorder).
- `app/main.py` — FastAPI: operations-board UI, case/chaos API, and the
  Inngest serve endpoint at `/api/inngest`.
- `app/store.py` — SQLite operations board (cases, timeline, batches,
  scores). Timeline writes are deduped because handler bodies replay.
- `app/static/index.html` — single-page board: house map, live timeline,
  primitive badges, chaos buttons, eval scoreboard. No build step.
- `scripts/smoke.py` — full-case verification drive. `tests/test_app.py` —
  registration + store unit checks.

Demo timings are accelerated and labeled in the UI (dryer ≈8s, debounce
quiet period 3s, approval timeout 120s). The sock's hiding place is
deterministic per case, so strategy order genuinely affects time-to-find.

## Submission pitch (~100 words)

> The Lost Sock Recovery Agency finds one missing sock before school using
> all twelve Inngest primitives. Intake validates in durable steps and fails
> fast on impossible cases. A flaky sock-matcher is invoked with its own
> retries. The search waits for parent approval, sleeps until the dryer
> finishes, and cancels instantly if the sock turns up. Note edits debounce,
> room searches fan out with per-kid concurrency lanes, family throttling,
> and urgency priority. Sightings batch into single writes. An experiment
> splits laundry-first vs room-first strategies, scored immediately and again
> by a deferred scorer when the sock is actually found. One sock. Twelve
> primitives. Zero duplicates.
