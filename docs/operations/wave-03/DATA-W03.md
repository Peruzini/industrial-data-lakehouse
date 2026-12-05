# Wave 03 — Gold dimensional products

Baseline Q02 1abf004bcd10a7d19fbe3568f3d536d56d706869, run 47543573623, 65 passed, 3/3 jobs. 19 entities, 18,571 initial rows; final 18,576 snapshot inputs = 18,419 accepted + 157 quarantined, 22 history versions, 20 current assets, 24 Bronze receipts, replay no-op. Evidence artifact 15942860950. No revalidation of unchanged Q02 at opening.

| Front | Branch | Ownership |
|---|---|---|
| D | feature/w03-d-dimensional | gold_dimensions/** and tests/w03_d: conformed dimensions, deterministic keys, as-of facts |
| E | feature/w03-e-production-cost | gold_commercial/** and tests/w03_e: executive, production and cost products |
| B | feature/w03-b-reliability | gold_reliability/** and tests/w03_b: equipment reliability, maintenance backlog and eligibility |
| O | feature/w03-o-publication | gold_ops/** and tests/w03_o: pinned input, pipeline health, product gates, publication |
| Q | integration/data-wave-03 | integrate, persist verified Delta, reconcile six marts against independent fixtures |

Four isolated candidates with common GOLD-CONTRACT.md; focused Spark tests only, one Q03 integrated gate. Existing 65-test evidence preserved. Shared workflow excludes w03 feature pushes; fix inherited artifact path from q01-tests.xml to actual q02-tests.xml in future runs. No paid cloud, main merge, Power BI visuals or Airflow. Q03 consumes actual verified Silver version manifest; no use of mutable latest. First implementations are bounded dev Spark candidates, not scale evidence.

Q03 acceptance: 10 conformed dimensions, nine fact interfaces with explicit grain, six marts with independent expected results, no fanout, approved revisions, local operational dates, historical equipment join, quality coverage, exact signed ledger reconciliation, null unavailable measures, product-specific gates and versioned publication. Gold persistence and full pipeline test required before gate. Missing history/allocations must not be manufactured. Actual technical and business gaps reported separately.
