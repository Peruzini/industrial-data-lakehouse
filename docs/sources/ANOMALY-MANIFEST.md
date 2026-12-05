# Dev anomaly manifest — deterministic test cases

| Case | Fixture | Expected |
|---|---|---|
| Duplicate, same content | change_batch repeats sequence 2 | one logical event; replay count |
| Out-of-order arrival | change_batch order 1,3,2,2 | Bronze preserves; Silver applies sequence |
| Logical deletion | sequence 3 DELETE | Bronze retains tombstone; Silver policy later |
| Malformed payload | JSONL adapter test | retain RAW_TEXT, not coerced |
| Conflicting identity | E fixture; same ID/sequence, changed hash | failed batch; no cursor advance |
| Missing required field / unknown FK | planned Silver fixture | quarantine or explicit pending-dimension policy |
| Retroactive history / schema evolution | planned Silver fixture | SCD2 correction with provenance |

The simulated change log is not actual PostgreSQL CDC. Snapshot source adapters remain bounded dev examples. Ordering is numeric for simulated S02 sequences; do not sort strings lexicographically. Changes carry one stable equipment ID and source sequence. Sequence uniqueness/tie conflicts and arrival-vs-effective-time policies must be reconciled with Q. No source-specific production retry/authentication or full typed data-quality validator yet.
