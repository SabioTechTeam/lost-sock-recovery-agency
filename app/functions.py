"""Inngest functions for the Lost Sock Recovery Agency.

All twelve 12-Days primitives are genuinely configured/executed here:
durable steps, fail fast, invoke, wait for event, sleep+cancel, concurrency
keys, throttling, debounce, fan-out, priority, batching, agent evals
(experimental experiment + deferred scorer in the Python SDK 0.5.21).
"""
from __future__ import annotations

import asyncio
import datetime
import os
from typing import Any

import inngest
from inngest.experimental import create_defer, experiment

from . import store

# --- Client -----------------------------------------------------------------
# Local Dev Server mode is the default for the demo. In production (Render),
# set INNGEST_EVENT_KEY + INNGEST_SIGNING_KEY and leave INNGEST_DEV unset.
_dev = os.getenv("INNGEST_DEV", "").lower() in ("1", "true", "yes") or not os.getenv(
    "INNGEST_EVENT_KEY"
)
if _dev:
    # The Dev Server is on localhost; some environments export proxy URLs
    # that httpx cannot parse, which would break client construction.
    for _k in list(os.environ):
        if "proxy" in _k.lower():
            del os.environ[_k]

client = inngest.Inngest(
    app_id="lost-sock-recovery-agency",
    is_production=not _dev,
    event_key=os.getenv("INNGEST_EVENT_KEY") or None,
    signing_key=os.getenv("INNGEST_SIGNING_KEY") or None,
)

MATCH_CASE = "event.data.caseId == async.data.caseId"


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


async def _native_score(case_id: str, name: str, variant: str, value: float, run_id: str | None) -> str:
    """Write the score to Inngest natively; record (don't hide) any failure.

    The local Dev Server may not implement the experimental metadata API;
    in that case the score still lands on the demo scoreboard and the
    timeline says plainly that the native write failed.
    """
    if not run_id:
        return "skipped: no parent run id"
    try:
        await client.score_experiment(
            experiment=experiment.ExperimentRef(
                experiment_name="search-strategy", variant=variant
            ),
            name=name,
            value=value,
            run_id=run_id,
        )
        return "ok"
    except Exception as exc:  # noqa: BLE001 - surfaced in UI/README, not hidden
        return f"failed: {type(exc).__name__}: {exc}"[:220]


async def _score_once(case_id: str, name: str, variant: str, value: float, run_id: str | None, source: str) -> dict[str, Any]:
    existing = [s for s in store.case_scores(case_id) if s["name"] == name]
    if existing:
        return {"recorded": False, "reason": "already scored", "source": source}
    native = await _native_score(case_id, name, variant, value, run_id)
    recorded = store.record_score(case_id, name, variant, value, native)
    store.timeline(
        case_id,
        "agent-evals",
        f"Score '{name}' = {value} credited to {variant}",
        f"via {source}; native Inngest score write: {native}",
        dedupe=f"{case_id}:score:{name}",
    )
    return {"recorded": recorded, "native": native, "source": source}


# --- Deferred outcome scorer (Agent Evals, part 2) ---------------------------
@create_defer(client, fn_id="outcome-scorer", name="Deferred outcome scorer")
async def outcome_scorer(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id = str(data["caseId"])
    variant = str(data.get("variant") or "unknown")
    parent_run_id = data.get("parentRunId")
    store.timeline(
        case_id,
        "agent-evals",
        "Deferred scorer armed",
        "Waiting for the real outcome before grading the search strategy.",
        dedupe=f"{case_id}:scorer-armed",
    )
    outcome = await ctx.step.wait_for_event(
        "wait-for-outcome",
        event="sock/outcome",
        if_exp=MATCH_CASE,
        timeout=datetime.timedelta(seconds=180),
    )
    found = bool(outcome and outcome.data.get("found"))

    async def score() -> dict[str, Any]:
        return await _score_once(
            case_id, "sock-found", variant, 1.0 if found else 0.0,
            parent_run_id, "deferred scorer (create_defer)",
        )

    return await ctx.step.run("score-outcome", score)


# --- Outcome recorder (fallback for cancelled parents) -----------------------
# A cancelled intake run cannot schedule deferred work, so when "sock found"
# cancels intake mid-sleep this plain function records the same outcome
# score. _score_once makes the two paths idempotent.
@client.create_function(
    fn_id="outcome-recorder",
    name="Outcome recorder (cancelled-parent fallback)",
    trigger=inngest.TriggerEvent(event="sock/outcome"),
)
async def outcome_recorder(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id = str(data["caseId"])
    case = store.get_case(case_id) or {}
    variant = str(data.get("variant") or case.get("variant") or "unknown")
    parent_run_id = data.get("parentRunId") or case.get("parentRunId")

    async def score() -> dict[str, Any]:
        return await _score_once(
            case_id, "sock-found", variant, 1.0 if data.get("found") else 0.0,
            parent_run_id, "outcome recorder",
        )

    return await ctx.step.run("record-outcome-score", score)


# --- Sock matcher child function (Invoke) ------------------------------------
@client.create_function(
    fn_id="sock-matcher",
    name="Sock matcher (flaky, own retries)",
    trigger=inngest.TriggerEvent(event="sock/matcher.requested"),
    retries=10,
)
async def sock_matcher(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id = str(data["caseId"])
    store.timeline(
        case_id,
        "invoke",
        f"Sock matcher attempt {ctx.attempt + 1}",
        "Child function with its own retry budget (10), invoked by intake.",
        dedupe=f"{case_id}:matcher-attempt:{ctx.attempt}",
    )
    if ctx.attempt < 3:
        # RetryAfterError keeps demo retries snappy (2s) instead of the
        # default exponential backoff, which would eat the 90s demo.
        raise inngest.RetryAfterError(
            f"matcher service busy (attempt {ctx.attempt + 1})",
            datetime.timedelta(seconds=2),
        )

    async def match() -> dict[str, Any]:
        return {
            "matchConfidence": 0.93,
            "mateDescription": f"Matching mate for: {data.get('description', 'sock')}",
            "attempts": ctx.attempt + 1,
        }

    result = await ctx.step.run("match-sock", match)
    store.timeline(
        case_id,
        "invoke",
        "Sock mate identified",
        f"Matcher succeeded on attempt {result['attempts']} at 93% confidence. Intake never restarted.",
        dedupe=f"{case_id}:matcher-done",
    )
    return result


# --- Case intake (durable steps, fail fast, experiment, wait, sleep, fan-out)
async def _intake_failure(ctx: inngest.Context) -> None:
    data = ctx.event.data or {}
    original = ((data.get("event") or {}).get("data") or {})
    case_id = original.get("caseId")
    error = (data.get("error") or {}).get("message") or "intake failed"
    if case_id:
        store.update_case(str(case_id), status="rejected")
        store.timeline(
            str(case_id),
            "fail-fast",
            "Parent notified: case rejected",
            f"on_failure handler fired once. Reason: {error}",
            dedupe=f"{case_id}:on-failure",
        )


@client.create_function(
    fn_id="case-intake",
    name="Case intake & search launch",
    trigger=inngest.TriggerEvent(event="sock/case.opened"),
    cancel=[
        inngest.Cancel(event="sock/found", if_exp=MATCH_CASE),
        inngest.Cancel(event="sock/case.cancelled", if_exp=MATCH_CASE),
    ],
    on_failure=_intake_failure,
    retries=2,
)
async def case_intake(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id = str(data["caseId"])
    store.update_case(case_id, parentRunId=ctx.run_id)

    async def validate() -> dict[str, Any]:
        problems = []
        if not str(data.get("description") or "").strip():
            problems.append("no sock description")
        if data.get("alreadyOnFoot"):
            problems.append("sock is already on the foot")
        try:
            if float(data.get("deadlineMinutes", 20)) < 1:
                problems.append("impossible deadline (under 1 minute)")
        except (TypeError, ValueError):
            problems.append("deadline is not a number")
        store.timeline(
            case_id,
            "durable-steps",
            "Step: validate-case",
            "Invalid cases fail fast; valid ones move on. This step's result is memoized.",
            dedupe=f"{case_id}:validate",
        )
        return {"valid": not problems, "problems": problems}

    validation = await ctx.step.run("validate-case", validate)
    if not validation["valid"]:
        store.timeline(
            case_id,
            "fail-fast",
            "Case rejected immediately (NonRetriableError)",
            "; ".join(validation["problems"]) + ". No retries — this can never succeed.",
            dedupe=f"{case_id}:rejected",
        )
        raise inngest.NonRetriableError(
            "Invalid sock case: " + "; ".join(validation["problems"])
        )

    async def profile() -> dict[str, Any]:
        store.timeline(
            case_id,
            "durable-steps",
            "Step: profile-sock",
            f"{data.get('description')} for {data.get('kidName')}; urgency={data.get('urgency')}.",
            dedupe=f"{case_id}:profile",
        )
        return {"kidId": data.get("kidId"), "urgency": data.get("urgency")}

    await ctx.step.run("profile-sock", profile)

    # Agent Evals, part 1: experiment splits the search strategy. Each
    # variant must do durable step work (SDK requirement).
    def plan_for(order: list[str], label: str):
        async def variant() -> dict[str, Any]:
            async def draft() -> dict[str, Any]:
                store.timeline(
                    case_id,
                    "agent-evals",
                    f"Experiment assigned strategy: {label}",
                    "group.experiment bucketed this case; assignment is replay-stable.",
                    dedupe=f"{case_id}:experiment",
                )
                return {"strategy": label, "roomOrder": order}

            return await ctx.step.run(f"draft-plan-{label}", draft)

        return variant

    laundry_order = ["laundry", "dog-bed", "bedroom", "under-bed", "backpack", "car"]
    room_order = ["bedroom", "under-bed", "backpack", "dog-bed", "car", "laundry"]
    exp = await ctx.group.experiment(
        "search-strategy",
        variants={
            "laundryfirst": plan_for(laundry_order, "laundryfirst"),
            "roomfirst": plan_for(room_order, "roomfirst"),
        },
        select=experiment.bucket(case_id, weights={"laundryfirst": 50, "roomfirst": 50}),
    )
    plan = exp.result
    variant = exp.variant
    store.update_case(case_id, variant=variant, plan=plan, status="matching")

    async def score_plan() -> dict[str, Any]:
        quality = 0.9 if plan["roomOrder"][0] in ("laundry", "bedroom") else 0.7
        return await _score_once(
            case_id, "plan-quality", variant, quality, ctx.run_id,
            "immediate score in intake",
        )

    await ctx.step.run("score-plan-quality", score_plan)

    match = await ctx.step.invoke(
        "invoke-sock-matcher",
        function=sock_matcher,
        data={"caseId": case_id, "description": data.get("description")},
    )

    store.update_case(case_id, status="awaiting-approval")
    store.timeline(
        case_id,
        "wait-for-event",
        "Waiting for parent approval",
        "Search does not launch until sock/case.approved arrives (demo timeout "
        f"{data.get('approvalTimeoutSeconds', 120)}s).",
        dedupe=f"{case_id}:wait-approval",
    )
    approval = await ctx.step.wait_for_event(
        "wait-for-approval",
        event="sock/case.approved",
        if_exp=MATCH_CASE,
        timeout=datetime.timedelta(seconds=int(data.get("approvalTimeoutSeconds") or 120)),
    )
    if approval is None:
        store.update_case(case_id, status="expired")
        store.timeline(
            case_id,
            "wait-for-event",
            "Approval timed out — case expired safely",
            "No search launched, nobody was woken up for a sock.",
            dedupe=f"{case_id}:approval-expired",
        )
        ctx.defer(
            "outcome-scorer",
            function=outcome_scorer,
            data={"caseId": case_id, "variant": variant, "parentRunId": ctx.run_id},
            experiment=exp.experiment_ref,
        )
        return {"status": "expired", "variant": variant}

    store.update_case(case_id, status="searching")
    store.timeline(
        case_id,
        "wait-for-event",
        "Parent approved the search",
        "Approval event matched this caseId; wrong-case approvals cannot release it.",
        dedupe=f"{case_id}:approved",
    )

    # Sleep until the dryer finishes — or wake early on dryer-done.
    # cancelOn (sock/found, sock/case.cancelled) can end this run mid-sleep.
    dryer_at = _now() + datetime.timedelta(seconds=int(data.get("dryerSeconds") or 8))
    store.timeline(
        case_id,
        "sleep-cancel",
        "Sleeping until the dryer finishes",
        f"step.sleep_until({dryer_at.isoformat()}) raced against sock/dryer.done. "
        "A sock-found event cancels this run outright.",
        dedupe=f"{case_id}:sleep-dryer",
    )

    async def sleep_step() -> str:
        await ctx.step.sleep_until("sleep-until-dryer-done", dryer_at)
        return "dryer timer elapsed"

    async def dryer_event_step() -> str:
        event = await ctx.step.wait_for_event(
            "wait-dryer-done",
            event="sock/dryer.done",
            if_exp=MATCH_CASE,
            timeout=datetime.timedelta(seconds=int(data.get("dryerSeconds") or 8) + 30),
        )
        return "dryer-done event" if event else "dryer wait timed out"

    race = await ctx.group.parallel(
        (sleep_step, dryer_event_step), parallel_mode=inngest.ParallelMode.RACE
    )
    store.timeline(
        case_id,
        "sleep-cancel",
        "Awake: dryer phase over",
        f"Wake reason: {race}. Fanning out room searches now.",
        dedupe=f"{case_id}:awake",
    )

    events = [
        inngest.Event(
            name="sock/room.search.requested",
            data={
                "caseId": case_id,
                "familyId": data.get("familyId") or "demo-family",
                "kidId": data.get("kidId"),
                "room": room,
                "urgency": data.get("urgency"),
                "description": data.get("description"),
                "variant": variant,
            },
        )
        for room in plan["roomOrder"]
    ]
    await ctx.step.send_event("fan-out-room-searches", events)
    store.timeline(
        case_id,
        "fan-out",
        f"Fanned out {len(events)} room searches",
        "One event and one run per room (" + ", ".join(plan["roomOrder"]) +
        "). A retry in one room can never duplicate another room.",
        dedupe=f"{case_id}:fan-out",
    )

    ctx.defer(
        "outcome-scorer",
        function=outcome_scorer,
        data={"caseId": case_id, "variant": variant, "parentRunId": ctx.run_id},
        experiment=exp.experiment_ref,
    )
    return {"status": "searching", "variant": variant, "match": match}


# --- Room search (concurrency keys + throttling + priority) -----------------
@client.create_function(
    fn_id="room-search",
    name="Room search (lanes, throttle, priority)",
    trigger=inngest.TriggerEvent(event="sock/room.search.requested"),
    concurrency=[
        inngest.Concurrency(limit=3),  # total search capacity
        inngest.Concurrency(key="event.data.kidId", limit=1),  # one lane per kid
    ],
    throttle=inngest.Throttle(
        key="event.data.familyId", limit=4, period=datetime.timedelta(seconds=10), burst=4
    ),
    priority=inngest.Priority(
        run="event.data.urgency == 'leaving' ? 300 : event.data.urgency == 'school' ? 120 : 0"
    ),
    retries=3,
)
async def room_search(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id, room = str(data["caseId"]), str(data["room"])
    label = store.ROOM_LABELS.get(room, room)
    case = store.get_case(case_id) or {}
    if case.get("status") == "found":
        return {"room": room, "skipped": "already recovered"}

    store.set_room(case_id, room, "searching")
    store.timeline(
        case_id,
        "concurrency",
        f"Search lane: {label}",
        "Running under concurrency=[total 3, per-kid lane 1], "
        "throttle=4 starts/10s per family, priority by urgency "
        f"({data.get('urgency')}).",
        dedupe=f"{case_id}:lane:{room}",
    )
    store.timeline(
        case_id, "throttling", "Room-search starts are throttled",
        "Bursts pace out at 4 starts per 10s instead of hammering the house.",
        dedupe=f"{case_id}:throttle",
    )
    if data.get("urgency") in ("school", "leaving"):
        store.timeline(
            case_id, "priority", "Urgent sock jumps the queue",
            f"urgency={data.get('urgency')} gets priority "
            f"{300 if data.get('urgency') == 'leaving' else 120} over gym socks (0).",
            dedupe=f"{case_id}:priority",
        )

    async def search() -> dict[str, Any]:
        await asyncio.sleep(0.7)
        if room == "dog-bed":
            attempts = store.bump_counter(f"{case_id}:dog-bed-search")
            if attempts == 1:
                raise inngest.RetryAfterError(
                    "dog moved; search interrupted (will retry this room only)",
                    datetime.timedelta(seconds=2),
                )
        found = store.hiding_place(case_id) == room
        store.set_room(case_id, room, "found" if found else "clear")
        store.timeline(
            case_id,
            "fan-out",
            f"{label}: {'SOCK FOUND' if found else 'clear'}",
            "This room's run is independent; its retries never re-search other rooms.",
            dedupe=f"{case_id}:room-result:{room}",
        )
        return {"room": room, "found": found}

    result = await ctx.step.run(f"search-{room}", search)
    if result["found"]:
        store.update_case(case_id, status="found", foundLocation=label)
        await ctx.step.send_event(
            "announce-found",
            [
                inngest.Event(name="sock/found", data={"caseId": case_id, "location": label}),
                inngest.Event(
                    name="sock/outcome",
                    data={"caseId": case_id, "found": True, "location": label,
                          "variant": data.get("variant")},
                ),
            ],
        )
    return result


# --- Note edits (Debounce) ----------------------------------------------------
@client.create_function(
    fn_id="note-regenerator",
    name="Case-note plan regenerator (debounced)",
    trigger=inngest.TriggerEvent(event="sock/case.note_edited"),
    debounce=inngest.Debounce(
        key="event.data.caseId",
        period=datetime.timedelta(seconds=3),
        timeout=datetime.timedelta(seconds=15),
    ),
)
async def note_regenerator(ctx: inngest.Context) -> dict[str, Any]:
    data = ctx.event.data
    case_id = str(data["caseId"])

    async def regenerate() -> dict[str, Any]:
        note = str(data.get("note") or "")
        store.update_case(case_id, note=note)
        store.timeline(
            case_id,
            "debounce",
            "Plan regenerated once, after the edits went quiet",
            f"Latest note wins: “{note}”. Rapid edits collapsed into this single run "
            "(3s quiet period, keyed by caseId).",
            dedupe=f"{case_id}:debounce:{note}",
        )
        return {"note": note}

    return await ctx.step.run("regenerate-plan", regenerate)


# --- Sightings (Batching) -----------------------------------------------------
@client.create_function(
    fn_id="sightings-writer",
    name="Sightings analytics writer (batched)",
    trigger=inngest.TriggerEvent(event="sock/sighting.reported"),
    batch_events=inngest.Batch(max_size=10, timeout=datetime.timedelta(seconds=5)),
)
async def sightings_writer(ctx: inngest.Context) -> dict[str, Any]:
    events = ctx.events or [ctx.event]
    case_id = str(events[0].data.get("caseId") or "unknown")

    async def write_batch() -> dict[str, Any]:
        store.record_batch(case_id, len(events))
        store.timeline(
            case_id,
            "batching",
            f"Wrote {len(events)} sightings in ONE analytics write",
            "batch_events maxSize=10, timeout=5s. A burst collapses into a few writes.",
            dedupe=f"{case_id}:batch:{len(store.get_batches(case_id))}:{len(events)}:{ctx.run_id}",
        )
        return {"written": len(events)}

    return await ctx.step.run("insert-sightings-batch", write_batch)


FUNCTIONS = [
    case_intake,
    sock_matcher,
    room_search,
    note_regenerator,
    sightings_writer,
    outcome_scorer,
    outcome_recorder,
]
