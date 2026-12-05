from industrial_lakehouse.simulation.dev_profile import (
    equipment, equipment_shifts, logical_digest, production, telemetry,
)


def test_dev_counts_and_determinism():
    for generator, expected in (
        (equipment, 20), (telemetry, 14400), (equipment_shifts, 1800), (production, 180)
    ):
        first = logical_digest(generator())
        assert first[0] == expected
        assert first == logical_digest(generator())


def test_telemetry_identity_and_seed():
    rows = list(telemetry())
    assert len({r["event_id"] for r in rows}) == 14400
    assert {r["equipment_id"] for r in rows} == {r["equipment_id"] for r in equipment()}
    assert logical_digest(telemetry(2)) != logical_digest(telemetry(3))
    assert rows[0]["event_timestamp"] == "2025-01-01T03:00:00Z"


def test_shift_time_and_decimal_nulls():
    for row in equipment_shifts():
        assert row["operating_minutes"] + row["idle_minutes"] <= row["scheduled_minutes"]
        assert (row["fuel_liters"] is None) != (row["energy_kwh"] is None)
