import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
os.environ["SOCK_DB_PATH"] = tempfile.mktemp(suffix=".db")
os.environ["INNGEST_DEV"] = "1"
for k in list(os.environ):
    if "proxy" in k.lower():
        del os.environ[k]

from app import store  # noqa: E402
from app.functions import FUNCTIONS  # noqa: E402


def test_all_functions_registered():
    ids = {f.id for f in FUNCTIONS}
    assert ids == {
        "lost-sock-recovery-agency-case-intake",
        "lost-sock-recovery-agency-sock-matcher",
        "lost-sock-recovery-agency-room-search",
        "lost-sock-recovery-agency-note-regenerator",
        "lost-sock-recovery-agency-sightings-writer",
        "lost-sock-recovery-agency-outcome-scorer",
        "lost-sock-recovery-agency-outcome-recorder",
    }


def test_store_roundtrip_and_dedupe():
    store.init_db()
    store.reset_all()
    case = store.create_case({"description": "Red sock", "kidId": "maya"})
    store.timeline(case["caseId"], "fan-out", "Fanned out", dedupe="x")
    store.timeline(case["caseId"], "fan-out", "Fanned out", dedupe="x")
    assert len(store.get_timeline(case["caseId"])) == 1
    assert store.hiding_place(case["caseId"]) in store.ROOMS
    assert store.record_score(case["caseId"], "sock-found", "laundryfirst", 1.0, "ok")
    assert not store.record_score(case["caseId"], "sock-found", "laundryfirst", 1.0, "ok")


if __name__ == "__main__":
    test_all_functions_registered()
    test_store_roundtrip_and_dedupe()
    print("unit tests passed")
