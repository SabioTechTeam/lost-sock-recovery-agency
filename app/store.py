"""SQLite state for the Lost Sock Recovery Agency demo.

The Inngest functions are the workflow engine; this store is the demo's
operations board (cases, timeline, batches, scores). Timeline writes use a
unique dedupe key because Inngest handler bodies replay as steps complete.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

ROOMS = ["laundry", "bedroom", "under-bed", "dog-bed", "car", "backpack"]
ROOM_LABELS = {
    "laundry": "Laundry room",
    "bedroom": "Bedroom floor",
    "under-bed": "Under the bed",
    "dog-bed": "Dog bed",
    "car": "Car footwell",
    "backpack": "Backpack",
}

_lock = threading.Lock()
_db_path = Path(os.getenv("SOCK_DB_PATH", "lost-sock.db"))


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    with _lock, _conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS cases (
                id TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                status TEXT NOT NULL,
                data TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS timeline (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                case_id TEXT NOT NULL,
                ts REAL NOT NULL,
                primitive TEXT NOT NULL,
                title TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                dedupe_key TEXT UNIQUE
            );
            CREATE TABLE IF NOT EXISTS batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                case_id TEXT NOT NULL,
                ts REAL NOT NULL,
                size INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS scores (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                case_id TEXT NOT NULL,
                ts REAL NOT NULL,
                name TEXT NOT NULL,
                variant TEXT NOT NULL,
                value REAL NOT NULL,
                native_write TEXT NOT NULL DEFAULT '',
                UNIQUE(case_id, name)
            );
            CREATE TABLE IF NOT EXISTS counters (
                key TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            """
        )


def hiding_place(case_id: str) -> str:
    digest = hashlib.sha256(case_id.encode()).hexdigest()
    return ROOMS[int(digest[:8], 16) % len(ROOMS)]


def create_case(data: dict[str, Any]) -> dict[str, Any]:
    target_room = data.get("targetRoom")
    if target_room in ROOMS:
        while True:
            candidate = "case-" + uuid.uuid4().hex[:8]
            if hiding_place(candidate) == target_room:
                case_id = candidate
                break
    else:
        case_id = "case-" + uuid.uuid4().hex[:8]
    case = {
        "caseId": case_id,
        "familyId": data.get("familyId") or "demo-family",
        "kidId": data.get("kidId") or "maya",
        "kidName": data.get("kidName") or "Maya (fictional)",
        "description": (data.get("description") or "").strip(),
        "urgency": data.get("urgency") or "school",
        "note": data.get("note") or "",
        "deadlineMinutes": data.get("deadlineMinutes", 20),
        "alreadyOnFoot": bool(data.get("alreadyOnFoot")),
        "dryerSeconds": int(data.get("dryerSeconds") or 8),
        "approvalTimeoutSeconds": int(data.get("approvalTimeoutSeconds") or 120),
        "variant": None,
        "parentRunId": None,
        "plan": None,
        "rooms": {room: "queued" for room in ROOMS},
        "foundLocation": None,
        "createdAt": time.time(),
    }
    with _lock, _conn() as conn:
        conn.execute(
            "INSERT INTO cases(id, created_at, status, data) VALUES(?,?,?,?)",
            (case_id, case["createdAt"], "intake", json.dumps(case)),
        )
    return case


def get_case(case_id: str) -> dict[str, Any] | None:
    with _lock, _conn() as conn:
        row = conn.execute("SELECT status, data FROM cases WHERE id=?", (case_id,)).fetchone()
    if not row:
        return None
    case = json.loads(row["data"])
    case["status"] = row["status"]
    return case


def latest_case() -> dict[str, Any] | None:
    with _lock, _conn() as conn:
        row = conn.execute("SELECT id FROM cases ORDER BY created_at DESC LIMIT 1").fetchone()
    return get_case(row["id"]) if row else None


def update_case(case_id: str, *, status: str | None = None, **fields: Any) -> dict[str, Any] | None:
    with _lock, _conn() as conn:
        row = conn.execute("SELECT status, data FROM cases WHERE id=?", (case_id,)).fetchone()
        if not row:
            return None
        case = json.loads(row["data"])
        case.update(fields)
        new_status = status or row["status"]
        conn.execute(
            "UPDATE cases SET status=?, data=? WHERE id=?",
            (new_status, json.dumps(case), case_id),
        )
        case["status"] = new_status
        return case


def set_room(case_id: str, room: str, state: str) -> None:
    case = get_case(case_id)
    if not case:
        return
    rooms = dict(case.get("rooms") or {})
    rooms[room] = state
    update_case(case_id, rooms=rooms)


def timeline(case_id: str, primitive: str, title: str, detail: str = "", dedupe: str | None = None) -> None:
    key = dedupe or f"{case_id}:{primitive}:{title}"
    with _lock, _conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO timeline(case_id, ts, primitive, title, detail, dedupe_key) VALUES(?,?,?,?,?,?)",
            (case_id, time.time(), primitive, title, detail, key),
        )


def get_timeline(case_id: str) -> list[dict[str, Any]]:
    with _lock, _conn() as conn:
        rows = conn.execute(
            "SELECT ts, primitive, title, detail FROM timeline WHERE case_id=? ORDER BY id",
            (case_id,),
        ).fetchall()
    return [dict(r) for r in rows]


def all_lit_primitives() -> list[str]:
    with _lock, _conn() as conn:
        rows = conn.execute("SELECT DISTINCT primitive FROM timeline ORDER BY primitive").fetchall()
    return [str(r["primitive"]) for r in rows]


def record_batch(case_id: str, size: int) -> None:
    with _lock, _conn() as conn:
        conn.execute(
            "INSERT INTO batches(case_id, ts, size) VALUES(?,?,?)",
            (case_id, time.time(), size),
        )


def get_batches(case_id: str) -> list[dict[str, Any]]:
    with _lock, _conn() as conn:
        rows = conn.execute(
            "SELECT ts, size FROM batches WHERE case_id=? ORDER BY id", (case_id,)
        ).fetchall()
    return [dict(r) for r in rows]


def record_score(case_id: str, name: str, variant: str, value: float, native_write: str) -> bool:
    """Returns True if this score was newly recorded (idempotent per case+name)."""
    with _lock, _conn() as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO scores(case_id, ts, name, variant, value, native_write) VALUES(?,?,?,?,?,?)",
            (case_id, time.time(), name, variant, value, native_write),
        )
        return cur.rowcount > 0


def scoreboard() -> list[dict[str, Any]]:
    with _lock, _conn() as conn:
        rows = conn.execute(
            """
            SELECT variant, name, COUNT(*) AS n, AVG(value) AS avg_value, SUM(value) AS total
            FROM scores GROUP BY variant, name ORDER BY variant, name
            """
        ).fetchall()
    return [dict(r) for r in rows]


def case_scores(case_id: str) -> list[dict[str, Any]]:
    with _lock, _conn() as conn:
        rows = conn.execute(
            "SELECT name, variant, value, native_write FROM scores WHERE case_id=? ORDER BY id",
            (case_id,),
        ).fetchall()
    return [dict(r) for r in rows]


def bump_counter(key: str) -> int:
    with _lock, _conn() as conn:
        conn.execute(
            "INSERT INTO counters(key, value) VALUES(?,1) ON CONFLICT(key) DO UPDATE SET value=value+1",
            (key,),
        )
        row = conn.execute("SELECT value FROM counters WHERE key=?", (key,)).fetchone()
    return int(row["value"])


def reset_all() -> None:
    with _lock, _conn() as conn:
        for table in ("cases", "timeline", "batches", "scores", "counters"):
            conn.execute(f"DELETE FROM {table}")
