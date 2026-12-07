import copy
import pytest

from industrial_lakehouse.platforms.api_provision import Blocked
from industrial_lakehouse.platforms import api_replay as replay


@pytest.mark.parametrize("stage", ["migration", "gold"])
def test_verified_replay(monkeypatch, stage):
    before = {"tables": [{"version": 0, "created": True, "count": 3}], "gate": "PASS"}
    if stage == "gold":
        before["tables"] = {"dim_x": before["tables"][0]}
    monkeypatch.setattr(replay.migration, "validate", lambda x: None)
    monkeypatch.setattr(replay.gold, "validate", lambda x, y: None)
    after = copy.deepcopy(before)
    replay.rows_of(after, stage)[0]["created"] = False
    assert replay.verify_replay(before, after, stage) == 1
    for field, value in [("created", True), ("version", 1), ("count", 4)]:
        changed = copy.deepcopy(after)
        replay.rows_of(changed, stage)[0][field] = value
        with pytest.raises(Blocked):
            replay.verify_replay(before, changed, stage)


def test_missing_created_flag_blocks(monkeypatch):
    monkeypatch.setattr(replay.migration, "validate", lambda x: None)
    before = {"tables": [{"version": 0, "created": True}]}
    with pytest.raises(Blocked):
        replay.verify_replay(before, {"tables": [{"version": 0}]}, "migration")


def test_uc_requires_identity():
    class Fake:
        def call(self, *args):
            return {"full_name": "workspace.industrial_dev.x", "table_type": "MANAGED",
                    "data_source_format": "DELTA"}
    with pytest.raises(Blocked, match="UC_IDENTITY_MISMATCH"):
        replay.inventory(Fake(), [{"table": "`workspace`.`industrial_dev`.`x`"}])
