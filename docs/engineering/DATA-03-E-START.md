# E1 — Bronze validation initial candidate

C2 bounded dev batch validator checks file and record digests, stable event identity, manifest linkage, UTC timestamps, extraction mode, record count, safe relative paths, and within-batch conflicting identity. Raw malformed domain payload remains untouched; duplicate identical envelope records are retained for classification by the persistence stage. Fail-closed on invalid manifest/envelope.

Interface: load_batch(manifest_path) -> (manifest, records). Tests use independent C2 fixture. Entire batch loaded in memory: acceptable only for bounded dev validation, not a scalable ingestion design. Contract changes (snapshot window strictness, UTC text and envelope parse-status field) need D/Q agreement. No Delta persistence, across-batch conflict/replay, quarantine store, result manifest or recovery yet. New tests in tests/bronze are authored but not selected by inherited CI. E2–E4 pending. Run python -m pytest tests/bronze -q.
