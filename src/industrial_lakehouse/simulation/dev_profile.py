"""Deterministic Wave 01 dev fixture; no external services or wall clock."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from zoneinfo import ZoneInfo

SEED = 20250101
SITE = "N01"
START = datetime(2025, 1, 1, tzinfo=ZoneInfo("America/Sao_Paulo"))
FLEET = {"TRK": 10, "EXC": 2, "LDR": 2, "DRL": 1, "DOZ": 1, "GRD": 1, "CRS": 2, "SCR": 1}
PROCESSES = ("EXTRACTION", "CRUSHING")


def stable_int(seed: int, *parts: object) -> int:
    key = json.dumps([seed, *parts], separators=(",", ":"), ensure_ascii=False)
    return int.from_bytes(hashlib.sha256(key.encode("utf-8")).digest()[:8], "big")


def utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def equipment():
    for family, count in FLEET.items():
        for index in range(1, count + 1):
            yield {
                "equipment_id": f"{SITE}-{family}{index:03}",
                "site_id": SITE,
                "equipment_type": family,
                "manufacturer": "Synthetic OEM",
                "model": family + "-DEMO",
                "commissioning_date": "2023-01-01",
                "nominal_capacity": "1.000",
                "capacity_unit": "DEMO_UNIT",
                "criticality": "HIGH" if family in {"CRS", "SCR"} else "MEDIUM",
                "status": "ACTIVE",
                "updated_at": utc(START),
            }


def telemetry(seed: int = SEED):
    for asset in equipment():
        asset_id = asset["equipment_id"]
        stationary = asset["equipment_type"] in {"CRS", "SCR"}
        for hour in range(30 * 24):
            stamp = utc(START + timedelta(hours=hour))
            value = stable_int(seed, "telemetry", asset_id, hour)
            state = ("RUNNING", "IDLE", "STOPPED")[0 if value % 10 < 8 else 1 + value % 2]
            yield {
                "event_id": f"TEL-{asset_id}-{stamp}",
                "equipment_id": asset_id,
                "event_timestamp": stamp,
                "temperature_c": 55 + (value % 350) / 10,
                "vibration_mm_s": (value % 80) / 10,
                "pressure_bar": None if stationary else float(100 + value % 80),
                "engine_rpm": None if stationary else float(900 + value % 900),
                "operating_state": state,
                "schema_version": "0.1.0",
            }


def equipment_shifts(seed: int = SEED):
    for asset in equipment():
        asset_id = asset["equipment_id"]
        stationary = asset["equipment_type"] in {"CRS", "SCR"}
        for shift in range(90):
            value = stable_int(seed, "equipment_shift", asset_id, shift)
            operating = 300 + value % 121
            idle = 30 + value % 20
            yield {
                "equipment_id": asset_id,
                "shift_start": utc(START + timedelta(hours=8 * shift)),
                "scheduled_minutes": 480,
                "operating_minutes": operating,
                "idle_minutes": idle,
                "fuel_liters": None if stationary else f"{operating / 2:.3f}",
                "energy_kwh": f"{operating * 2:.3f}" if stationary else None,
            }


def production(seed: int = SEED):
    for shift in range(90):
        stamp = utc(START + timedelta(hours=8 * shift))
        for process in PROCESSES:
            value = stable_int(seed, "production", shift, process)
            tons = 1000 + value % 301 if process == "EXTRACTION" else 700 + value % 201
            yield {
                "production_id": f"P-{SITE}-{process}-{shift:03}",
                "site_id": SITE,
                "process_id": process,
                "shift_start": stamp,
                "produced_tons": f"{tons}.000",
                "operating_minutes": 400,
                "measurement_basis": "DRY",
                "updated_at": stamp,
            }


def logical_digest(records) -> tuple[int, str]:
    digest = hashlib.sha256()
    count = 0
    for row in records:
        line = json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        digest.update(line.encode("utf-8") + b"\n")
        count += 1
    return count, digest.hexdigest()
