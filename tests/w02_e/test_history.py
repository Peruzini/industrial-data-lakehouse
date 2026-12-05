import pytest

from industrial_lakehouse.silver_history.history import rebuild


def event(day, sequence, operation, **values):
    return {"asset_id": "A1", "effective_at": f"2025-01-{day:02}T00:00:00Z",
            "sequence": sequence, "operation": operation, "values": values}


def test_late_event_same_time_delete_reinsert_and_replay():
    initial = event(1, 1, "INSERT", site="N", status="ACTIVE")
    transfer = event(3, 2, "UPDATE", site="S")
    late = event(2, 4, "UPDATE", status="INACTIVE")
    same = event(3, 3, "UPDATE", status="ACTIVE")
    delete = event(4, 5, "DELETE")
    reinsert = event(6, 6, "INSERT", site="N", status="ACTIVE")
    events = [same, delete, initial, transfer, late, reinsert, transfer]
    history, audit = rebuild("A1", events, ["site", "status"])
    assert len(history) == 4
    assert history[1]["values"]["status"] == "INACTIVE"
    assert history[2]["values"] == {"site": "S", "status": "ACTIVE"}
    assert history[2]["valid_to"] == "2025-01-04T00:00:00+00:00"
    assert history[3]["valid_from"] == "2025-01-06T00:00:00+00:00"
    assert sum(r["is_current"] for r in history) == 1
    assert audit["duplicates"] == 1
    assert rebuild("A1", reversed(events), ["site", "status"]) == (history, audit)


def test_conflict_and_missing_initial():
    initial = event(1, 1, "INSERT", site="N")
    with pytest.raises(ValueError, match="conflicting"):
        rebuild("A1", [initial, event(1, 1, "INSERT", site="S")], ["site"])
    with pytest.raises(ValueError, match="without active"):
        rebuild("A1", [event(1, 1, "UPDATE", site="S")], ["site"])


def test_deleted_asset_has_no_current_version():
    history, _ = rebuild("A1", [event(1, 1, "INSERT", site="N"),
                               event(2, 2, "DELETE")], ["site"])
    assert not history[0]["is_current"]
    assert history[0]["valid_to"] is not None
