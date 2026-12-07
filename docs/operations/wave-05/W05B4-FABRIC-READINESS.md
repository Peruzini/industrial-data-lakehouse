# W05B4 — Microsoft Fabric readiness and Databricks closure gate

## Status
Databricks API-01 through API-07 live PASS. Managed replay workflow 47722602633 PASS: 72/72 verified, no new tables or altered versions/identities/reports. Databricks technical closure approved; temporary PAT revocation and removal of the GitHub environment token are owner actions. Fabric live execution requires independent eligibility and authorization. Preserve the 73 verified managed Delta tables (72 release tables plus smoke). No new Databricks computation or transfer for this documentation change.

## Fabric scope
Synthetic noncommercial DEV. Reuse certified artifact 16004717611 (run 47690618688, source 8c2c596bc6a466572a6a8d3cec3d67ea414f235f). ZIP SHA-256 d404ff289df4fbbc90eeabc9b7bd60e5acb1ef5a16d7da781917909b9b10f6ac, manifest SHA-256 5ef6a9d851843ea72be44bd8935f0d999d2b0979f7abd2c3702afb8fa35a3a33. 103 files, 73 Parquet, 29 evidence and 1 manifest. 47 snapshot tables (1 Bronze/21 Silver/25 Gold), 25 native Gold, 925 mart rows. No dependency on Databricks storage for portability. Artifact expires 2027-03-06; check availability before any transfer.

## Proposed architecture
GitHub Actions -> Microsoft Entra ID token -> Fabric REST API (workspace, Lakehouse, notebook and job discovery) -> OneLake Files API (certified package) -> Fabric Spark notebook (managed Delta migration) -> native Gold reconstruction -> independent business oracle -> durable evidence. Keep migrated reference and native output names separate. Prefer one dedicated development Lakehouse, schema-enabled if confirmed supported, with distinct run keys. Avoid shortcuts to Databricks as the primary evidence path. No paid capacity provisioning.

| Gate | Work | Acceptance |
|---|---|---|
| FAB-01 | Eligibility, capacity and read-only authentication | Owner confirms active eligible trial/existing approved capacity, expiry and tenant permissions; authenticated workspace listing; no writes |
| FAB-02 | Workspace/Lakehouse discovery | Read-only inventory of exact approved workspace, capacity type/status, Lakehouse IDs and runtime |
| FAB-03 | Create-only provisioning and minimal notebook | Explicit authorization; one dedicated Lakehouse if absent; no existing item overwrite; one synthetic managed Delta row and typed versioned readback |
| FAB-04 | OneLake transfer | Exact original archive and manifest SHA-256, 103/103 file readbacks, no overwrite, inventory exact |
| FAB-05 | Snapshot migration | 47/47 tables, same schema/count and bidirectional EXCEPT ALL, pinned Delta versions |
| FAB-06 | Native Gold | 25/25 tables, six independent oracle checks, 925 mart rows, same production/cost/coverage metrics |
| FAB-07 | Replay and presentation | Same identities/versions/report hashes, zero new tables, durable sanitized evidence; no scheduled job unless separately approved |

## Authentication and capacity controls
Fabric REST API uses Microsoft Entra access token for Fabric API audience; OneLake requires its supported storage audience separately. Prefer scoped delegated access for discovery if available; service principal or workload identity only if tenant allows it and workspace permissions are explicitly assigned. Do not assume GitHub OIDC or service principals are enabled. Never post access tokens in chat, repository or logs; use a dedicated restricted GitHub environment after owner setup. Verify actual account eligibility: standard trial is 60 days and availability is tenant/region dependent; trial expiry can deactivate items and retention is limited. No paid F/P SKU purchase, no automatic upgrade, no scheduled processing, no access to other workspaces. Capture deadline and preserve evidence before expiry. Stop on missing prerequisites.

## References (Microsoft Learn)
- Trial: https://learn.microsoft.com/en-us/fabric/get-started/fabric-trial
- Lakehouse REST: https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-api
- OneLake access: https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api
- Notebook APIs: https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-public-api
- Lakehouse schemas: https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas

## Explicit nonclaims
Fabric not provisioned or authenticated yet; trial availability and permission not verified. No Fabric compute run. Power BI consumption remains future scope. Native Bronze/Silver managed ETL, scheduled operations, and production-scale validation remain unverified. Databricks technical closeout is supported by [durable replay evidence](../../evidence/databricks/w05-managed-replay.json); credential cleanup remains unconfirmed. Main remains unchanged.
