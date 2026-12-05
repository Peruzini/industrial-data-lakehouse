# W02 D — initial candidate

Canonical immutable snapshot batch for each of 19 reconciled entities using Q01 dev catalog, registry key, payload hashes and existing C2 manifest. Tests cover roundtrip of all payloads, unique event IDs within each entity and deterministic replay. This is a fixture adapter, NOT real transport for every entity or actual Bronze persistence. Q01 used different record identities for selected sources; W02 uses an isolated new dev dataset and table, not append into Q01's table. Preserve Q01 evidence.

Next: route declared S01 CSV, S02 PostgreSQL, S03 local REST and S04 JSONL by entity; normalize CSV through schema with explicit null handling, source sequence, stable record identity and provenance; generate new full equipment snapshots and explicit change patches, missing/invalid/FK/late fixtures; reconcile each entity actual Bronze count in Q02. No shared registry change.
