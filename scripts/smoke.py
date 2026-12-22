"""Drive a full case through the API and assert the timeline fills.

Prereqs: app on :8000 and Inngest Dev Server on :8288 (see README).
Usage: .venv/bin/python scripts/smoke.py [base_url]
"""
from __future__ import annotations

import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def wait_for(client: httpx.Client, case_id: str, predicate, label: str, timeout: float = 90):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = client.get(f"{BASE}/api/state", params={"caseId": case_id}).json()
        if predicate(last):
            print(f"PASS {label}")
            return last
        time.sleep(1.5)
    print(f"FAIL {label}; last state: {last}")
    raise SystemExit(1)


def main() -> None:
    with httpx.Client(timeout=15, trust_env=False) as client:
        health = client.get(f"{BASE}/api/health").json()
        print("health:", health)
        assert health["inngestReachable"], "Inngest Dev Server not reachable on :8288"
        client.post(f"{BASE}/api/reset")

        # Happy path case.
        r = client.post(f"{BASE}/api/cases", json={
            "kidId": "maya", "kidName": "Maya (fictional)",
            "description": "Blue striped school sock, left foot",
            "urgency": "leaving", "note": "Last seen near laundry",
            "deadlineMinutes": 20, "dryerSeconds": 6, "approvalTimeoutSeconds": 120,
        })
        r.raise_for_status()
        case_id = r.json()["case"]["caseId"]
        print("case:", case_id)

        # Debounce: 8 rapid note edits.
        for i in range(8):
            client.post(f"{BASE}/api/cases/{case_id}/note",
                        json={"note": f"edit {i}: check the dog bed"}).raise_for_status()
            time.sleep(0.2)

        state = wait_for(
            client, case_id,
            lambda s: any(t["primitive"] == "wait-for-event" for t in s["timeline"]),
            "intake reached approval wait (durable steps + experiment + invoke matcher)",
        )
        assert state["case"]["variant"] in ("laundryfirst", "roomfirst"), state["case"]

        client.post(f"{BASE}/api/cases/{case_id}/approve").raise_for_status()
        client.post(f"{BASE}/api/cases/{case_id}/dryer-done").raise_for_status()
        client.post(f"{BASE}/api/cases/{case_id}/sightings-burst",
                    params={"count": 24}).raise_for_status()

        state = wait_for(
            client, case_id,
            lambda s: s["case"]["status"] == "found",
            "sock found via fan-out room searches", timeout=120,
        )
        state = wait_for(
            client, case_id,
            lambda s: any(sc["name"] == "sock-found" for sc in s["scores"])
            and sum(b["size"] for b in s["batches"]) >= 24,
            "outcome scored + sightings batched", timeout=60,
        )
        badges = set(state["badges"])
        print("badges lit:", sorted(badges))
        print("batches:", [b["size"] for b in state["batches"]])
        print("scores:", state["scores"])
        expected = {"durable-steps", "invoke", "wait-for-event", "sleep-cancel",
                    "concurrency", "throttling", "debounce", "fan-out",
                    "priority", "batching", "agent-evals"}
        missing = expected - badges
        assert not missing, f"missing badges: {missing}"
        print("PASS happy path: 11/12 badges (fail-fast is the impossible case)")

        # Fail-fast case.
        r = client.post(f"{BASE}/api/cases", json={
            "kidId": "leo", "kidName": "Leo (fictional)", "description": "",
            "urgency": "school", "alreadyOnFoot": True, "deadlineMinutes": 0,
        })
        r.raise_for_status()
        bad_id = r.json()["case"]["caseId"]
        state = wait_for(
            client, bad_id,
            lambda s: s["case"]["status"] == "rejected"
            and any(t["primitive"] == "fail-fast" for t in s["timeline"]),
            "impossible case rejected via NonRetriableError + on_failure", timeout=60,
        )
        print("PASS fail-fast")
        print("ALL SMOKE CHECKS PASSED")


if __name__ == "__main__":
    main()
