# W05B3 — Managed execution consolidation

The seven real API gate results are preserved in [structured evidence](../../evidence/databricks/w05-managed-execution.json), transcribed programmatically from successful job logs. These are durable Git evidence, not copies of private credentials or full raw logs.

## Managed DEV acceptance

- API-05: original artifact 16004717611, 103/103 SHA-256 verified files, 55 directories, 10,265,351 bytes.
- API-06: 47 managed Delta tables, 56,535 physical records (18,581 Bronze, 18,598 Silver, 19,356 Gold); exact bidirectional row equality; all versions 0.
- API-07: 25 native Gold tables, 6/6 independent business checks, 925 mart rows; all versions 0. 73 managed Delta tables verified across smoke, migrated and native sets.
- Source commit 8c2c596bc6a466572a6a8d3cec3d67ea414f235f; native bundle 6009852b9eb4502f7e0165dd053119dade830a562518a78b71c811ecf74f44eb.
- [API-06 live](https://github.com/Peruzini/industrial-data-lakehouse/actions/runs/47712796756), [API-07 live](https://github.com/Peruzini/industrial-data-lakehouse/actions/runs/47718313573).

## Replay gate — PASS

Use existing certified notebooks, new stable replay tokens distinct from first-run tokens. Before execution compare deployed source, existing report bytes, and UC object identities for every target. Execute migration and Gold sequentially, with no new deployment or transfer. Require zero created tables, same versions and complete result except created flags, identical UC table identities, unchanged SHA-256 of both publication reports. Abort on missing objects or divergence; no overwrites/deletes. Existing create-only notebooks could create a missing target if a concurrent actor deletes it after preflight; do not run concurrent changes. No distributed lock is claimed. One run per stage, no retry, no paid provisioning. Live workflow 47722602633 passed both stages: 47/47 + 25/25, zero creations, version/identity/output/report-byte parity. [Permanent replay evidence](../../evidence/databricks/w05-managed-replay.json).

## Boundaries

Synthetic DEV only, not enterprise production or billing attestation. Native Bronze/Silver ETL, ongoing scheduled runs, production-scale throughput and Fabric managed execution remain unverified. Gold was reconstructed natively from migrated Silver. PR remains draft; no merge into main. Revoke temporary PAT after managed tasks conclude.
