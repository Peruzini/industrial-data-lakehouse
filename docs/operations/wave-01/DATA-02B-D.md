# Front D — Synthetic sources (DATA-02B-D)

Branch: feature/data-02b-d-sources. Ownership: contracts/**, src/industrial_lakehouse/simulation/**, src/industrial_lakehouse/ingestion/**, tests/sources/**, docs/sources/**. No changes to shared CI/dependencies without Q proposal.

D1: complete source contracts and referential entities (site, area, equipment type, component, cost center, shift, process, failure/maintenance classification), explicit failure/downtime and budget contracts, order estimates and repair duration, source revision/sequence/delete policies. Reconcile seven initial drafts; update contract inventory tests by proposal to Q.
D2: deterministic seed/profile generator with independent streams and stable keys. Implement dev dataset and anomaly manifest (duplicate, conflicting ID, late arrival, missing field, invalid foreign key, retroactive revision, delete, malformed payload). Use logical hashes and expected counts. No full MVP/stress generation in CI.
D3: four source simulations: CSV ERP, PostgreSQL maintenance (schema/seed and extraction), paginated REST production (stable ordering, bounded retries and cursor), JSONL IoT. Expose fixtures and adapters emitting C2 envelope/manifest. Use local-only credentials via env, no actual SAP/IoT access.
D4: unit/contract/adapter tests including two reproducible generations and explicit pagination/ordering, error/retry and malformed preservation. Document actual counts and limitations. Handoff D with sample manifest, source registry and contract change requests. No Gold or Bronze implementation.
