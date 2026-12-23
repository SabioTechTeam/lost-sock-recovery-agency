"""FastAPI app: operations board UI + case API + Inngest serve endpoint."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import httpx
import inngest
import inngest.fast_api
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from . import store
from .functions import FUNCTIONS, client

store.init_db()
app = FastAPI(title="Lost Sock Recovery Agency")
inngest.fast_api.serve(app, client, FUNCTIONS)

STATIC = Path(__file__).parent / "static"
PRIMITIVES = [
    ("durable-steps", "1 · Durable steps"),
    ("fail-fast", "2 · Fail fast"),
    ("invoke", "3 · Invoke"),
    ("wait-for-event", "4 · Wait for event"),
    ("sleep-cancel", "5 · Sleep + cancel"),
    ("concurrency", "6 · Concurrency keys"),
    ("throttling", "7 · Throttling"),
    ("debounce", "8 · Debounce"),
    ("fan-out", "9 · Fan-out"),
    ("priority", "10 · Priority"),
    ("batching", "11 · Batching"),
    ("agent-evals", "12 · Agent evals"),
]


class CaseIn(BaseModel):
    kidId: str = "maya"
    kidName: str = "Maya (fictional)"
    description: str = "Blue striped school sock, left foot"
    urgency: str = "school"
    note: str = ""
    deadlineMinutes: float = 20
    alreadyOnFoot: bool = False
    dryerSeconds: int = 8
    approvalTimeoutSeconds: int = 600
    targetRoom: str | None = None
    familyId: str | None = None


class NoteIn(BaseModel):
    note: str


class FoundIn(BaseModel):
    location: str = "Dog bed (chaos button)"


async def send_or_503(events: inngest.Event | list[inngest.Event]) -> list[str]:
    try:
        return await client.send(events)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=503,
            detail=(
                "Inngest is not reachable, so no workflow was started. "
                "Locally, start the Dev Server (see README) and retry. "
                f"Send error: {type(exc).__name__}: {exc}"
            ),
        ) from exc


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/health")
async def health() -> dict[str, Any]:
    dev = not client.is_production
    reachable = None
    if dev:
        try:
            async with httpx.AsyncClient(timeout=2) as http:
                resp = await http.get("http://127.0.0.1:8288/")
            reachable = resp.status_code < 500
        except Exception:  # noqa: BLE001
            reachable = False
    return {
        "ok": True,
        "mode": "dev-server" if dev else "cloud",
        "inngestReachable": reachable,
        "functions": [f.id for f in FUNCTIONS],
    }


@app.post("/api/cases")
async def create_case(payload: CaseIn) -> JSONResponse:
    case = store.create_case(payload.model_dump())
    store.timeline(
        case["caseId"], "durable-steps", "Case opened",
        f"{case['description']} · {case['kidName']} · urgency={case['urgency']}",
        dedupe=f"{case['caseId']}:opened",
    )
    try:
        ids = await send_or_503(
            inngest.Event(name="sock/case.opened", data=case)
        )
    except HTTPException as exc:
        store.update_case(case["caseId"], status="inngest-unreachable")
        return JSONResponse(
            status_code=503,
            content={"case": store.get_case(case["caseId"]), "error": exc.detail},
        )
    return JSONResponse(content={"case": store.get_case(case["caseId"]), "eventIds": ids})


def _require_case(case_id: str) -> dict[str, Any]:
    case = store.get_case(case_id)
    if not case:
        raise HTTPException(status_code=404, detail="case not found")
    return case


@app.post("/api/cases/{case_id}/approve")
async def approve(case_id: str) -> dict[str, Any]:
    _require_case(case_id)
    ids = await send_or_503(inngest.Event(name="sock/case.approved", data={"caseId": case_id}))
    return {"eventIds": ids}


@app.post("/api/cases/{case_id}/note")
async def note(case_id: str, payload: NoteIn) -> dict[str, Any]:
    _require_case(case_id)
    ids = await send_or_503(
        inngest.Event(name="sock/case.note_edited", data={"caseId": case_id, "note": payload.note})
    )
    return {"eventIds": ids}


@app.post("/api/cases/{case_id}/dryer-done")
async def dryer_done(case_id: str) -> dict[str, Any]:
    _require_case(case_id)
    ids = await send_or_503(inngest.Event(name="sock/dryer.done", data={"caseId": case_id}))
    return {"eventIds": ids}


@app.post("/api/cases/{case_id}/found")
async def found(case_id: str, payload: FoundIn) -> dict[str, Any]:
    case = _require_case(case_id)
    store.update_case(case_id, status="found", foundLocation=payload.location)
    store.timeline(
        case_id, "sleep-cancel", "Sock found — cancelling in-flight work",
        f"Found at {payload.location}. sock/found cancels a sleeping/waiting intake run.",
        dedupe=f"{case_id}:chaos-found",
    )
    ids = await send_or_503([
        inngest.Event(name="sock/found", data={"caseId": case_id, "location": payload.location}),
        inngest.Event(name="sock/outcome", data={
            "caseId": case_id, "found": True, "location": payload.location,
            "variant": case.get("variant"), "parentRunId": case.get("parentRunId"),
        }),
    ])
    return {"eventIds": ids}


@app.post("/api/cases/{case_id}/cancel")
async def cancel(case_id: str) -> dict[str, Any]:
    case = _require_case(case_id)
    store.update_case(case_id, status="cancelled")
    ids = await send_or_503([
        inngest.Event(name="sock/case.cancelled", data={"caseId": case_id}),
        inngest.Event(name="sock/outcome", data={
            "caseId": case_id, "found": False, "variant": case.get("variant"),
            "parentRunId": case.get("parentRunId"),
        }),
    ])
    return {"eventIds": ids}


@app.post("/api/cases/{case_id}/sightings-burst")
async def sightings_burst(case_id: str, count: int = 24) -> dict[str, Any]:
    _require_case(case_id)
    events = [
        inngest.Event(name="sock/sighting.reported", data={
            "caseId": case_id, "room": store.ROOMS[i % len(store.ROOMS)],
            "confidence": round(0.4 + (i % 6) * 0.1, 2),
        })
        for i in range(count)
    ]
    ids = await send_or_503(events)
    return {"sent": count, "eventIds": ids}


@app.post("/api/reset")
async def reset() -> dict[str, Any]:
    store.reset_all()
    return {"ok": True}


@app.get("/api/state")
async def state(caseId: str | None = None) -> dict[str, Any]:
    session_badges = store.all_lit_primitives()
    case = store.get_case(caseId) if caseId else store.latest_case()
    if not case:
        return {"case": None, "timeline": [], "badges": [], "sessionBadges": session_badges,
                "batches": [], "scores": [], "scoreboard": store.scoreboard(),
                "primitives": PRIMITIVES, "roomLabels": store.ROOM_LABELS}
    timeline = store.get_timeline(case["caseId"])
    lit = sorted({t["primitive"] for t in timeline})
    return {
        "case": case,
        "timeline": timeline,
        "badges": lit,
        "sessionBadges": session_badges,
        "batches": store.get_batches(case["caseId"]),
        "scores": store.case_scores(case["caseId"]),
        "scoreboard": store.scoreboard(),
        "primitives": PRIMITIVES,
        "roomLabels": store.ROOM_LABELS,
    }
