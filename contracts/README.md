# Source contract registry — v0.1.0

Seven initial machine-readable draft contracts, based on DATA-01B. Each declares source, grain, key, fields (type and nullability) and business rules. These are a project-specific schema, not JSON Schema or ODCS compliance. The structural tests do not certify row-level data quality.

Breaking changes require a major version, migration and approval. Compatible nullable additions require a minor version; clarifications use patches. UTC timestamps; local shifts in America/Sao_Paulo. Decimal precision and enums are explicit where known. Before Data wave: specify separate failure/downtime, budget and dimension contracts, source sequences, revisions and foreign-key policies. No generator may treat a draft as frozen without integration approval.
