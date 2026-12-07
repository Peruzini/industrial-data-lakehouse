# TerraNova Mining & Metals — Industrial Lakehouse case study

**Portfolio | Synthetic industrial data | Data Engineering / Operational Intelligence**

A reproducible engineering case for integrating heterogeneous industrial data, versioning Delta Lake snapshots, validating data quality and reconstructing a dimensional analytical model in a managed Spark environment.

## Architecture

```mermaid
flowchart LR
  S["CSV · PostgreSQL · REST · JSONL"] --> B["Bronze / Delta"]
  B --> V["Silver / Quality + SCD2"]
  V --> G["Gold / 10 dims · 9 facts · 6 marts"]
  G --> A["Certified snapshot · Parquet + SHA-256"]
  A --> D["Databricks Unity Catalog · 47 migrated tables"]
  D --> N["Serverless native Gold · 25 tables"]
  N --> P["Analytical consumption · Power BI planned"]
```

Local DEV pipeline: actual Airflow dag.test orchestration with recovery/replay checks, data contracts, quarantine, lineage and governance. Managed DEV: GitHub Actions + Databricks REST APIs, UC volumes, Serverless notebooks, create-only SQL CTAS, versioned reads and independent reconciliation.

## Demonstrated outcomes

| Measure | Result |
|---|---:|
| Source entities | 19 |
| Certified files transferred | 103/103 |
| Managed snapshot tables | 47/47 |
| Native Gold tables | 25/25 |
| Independent data mart checks | 6/6 |
| Data mart rows | 925 |
| Managed replay tables | 72/72 |
| New tables or changed versions on replay | 0 |
| Physical rows in migrated layers | 56,535 |

## Business results

Extraction 103,478 t; crushing 72,027 t (distinct process measures, not additive). Actual cost BRL 36,000 vs budget BRL 35,000; unfavorable variance BRL 1,000 (+2.86%). Five incomplete equipment days, 15 missing shifts. Unsupported MTTR and cost-per-ton remain null instead of invented measures.

## Engineering choices

- Immutable source artifact and SHA-256 validation, with exact remote readback.
- Named managed Delta tables, no overwrite, version-pinned equality using bidirectional EXCEPT ALL.
- Standalone notebooks and pinned bundle of 17 certified modules to avoid workspace import failures.
- Six independent business-oracle checks rather than only comparing with prior output.
- Separate migrated reference and reconstructed native Gold namespaces.

## Verification and limitations

[Permanent machine-readable evidence](../evidence/databricks/w05-managed-execution.json) · [API-06 execution](https://github.com/Peruzini/industrial-data-lakehouse/actions/runs/47712796756) · [API-07 execution](https://github.com/Peruzini/industrial-data-lakehouse/actions/runs/47718313573) · [Replay evidence](../evidence/databricks/w05-managed-replay.json) · [Operational acceptance](../operations/wave-05/W05B3-DATABRICKS.md).

DEV: one site, 20 assets, 30 days; MVP target three sites/120 assets/365 days, not a measured production-scale benchmark. Fabric and Power BI managed integration not yet certified. Native Bronze/Silver processing in Databricks not certified. Sequential live managed replay PASS; all 72 release table IDs, versions, exact results and both publication report hashes unchanged. Concurrent changes were not certified. No real employer or customer data. Free Edition was declared by the owner; no independent billing verification. Candidate documentation, main unchanged.
