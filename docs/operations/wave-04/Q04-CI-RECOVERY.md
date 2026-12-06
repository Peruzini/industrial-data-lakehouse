# Q04 — receipt/artifact namespace recovery

Run 47671618243: 88/88 regression tests, Compose PASS; real Airflow retry, Sources/Bronze/Silver/Gold, injected governance block and resumed governance PASS. Lineage failed before executing its handler. Downloaded artifact 15997870032 confirms governance.json contains the governance stage receipt whose output.artifacts references governance.json itself, with the hash of the overwritten report. Thus the next stage's artifact validation fails closed. Lineage had the same filename collision.

Separate governance-report.json and lineage-report.json from reserved stage receipts governance.json and lineage.json. Update runtime outputs, release verifier, live DagRun assertions and evidence collection. Add a regression rejecting reserved receipt paths as artifacts. This changes no business calculation, skips no gate and preserves previous evidence. New full CI required for the corrected candidate. No W05 authorization until Q04 passes.
