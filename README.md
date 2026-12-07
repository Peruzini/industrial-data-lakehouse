# Industrial Data Lakehouse

**End-to-end Industrial Data Engineering & Operational Intelligence**

A reproducible portfolio project for industrial data engineering: heterogeneous sources, PySpark, Delta Lake, Medallion architecture, data quality, historical dimensions, orchestration and analytical consumption.

**Status (W05B4A — managed DEV certified):** local DEV Medallion pipeline and Airflow recovery validated; Databricks Free Edition managed DEV snapshot migration (47 tables) and native Gold reconstruction (25 tables, six data marts) verified. Sequential managed replay verified for all 72 release tables, with zero creations or version changes; native Bronze/Silver, Fabric and Power BI managed integration not yet certified. [Technical case study](docs/portfolio/DATABRICKS.md) · [Real execution evidence](docs/evidence/databricks/w05-managed-execution.json) · [Replay evidence](docs/evidence/databricks/w05-managed-replay.json).

## Business scenario

Fictional TerraNova Mining & Metals: deterministic synthetic production, maintenance, telemetry and costs. Verified DEV covers one site, 20 assets and 30 days. The MVP target covers three sites, 120 assets and 4,204,800 potential telemetry readings over 365 days. No employer or customer data is used.

## Architecture

```text
CSV / PostgreSQL / REST / JSONL (synthetic sources)
                 |
           incremental ingestion
                 |
        Bronze -> Silver -> Gold (Delta)
                 |
       SQL / semantic model / Power BI
```

Cross-cutting: data contracts, audit metadata, quality gates, Airflow, observability and CI.

## Quick start — foundation only

Prerequisites: Python 3.11, Java 17, network access to PyPI and Maven Central. Run from repository root.

```bash
python -m venv .venv
# Activate the environment for your OS
python -m pip install -r requirements-dev.txt
python -m pytest -m "not integration"
python -m pytest -m integration
```

Docker alternative: copy `.env.example` to `.env`, set a local-only password, then run:

```bash
docker compose config --quiet
docker compose up -d --wait postgres
docker compose run --rm spark
docker compose down
```

The Spark container runs the smoke suite and downloads Delta JVM dependencies on first execution. PostgreSQL is a source skeleton; no industrial tables are loaded yet. No paid services are required.

## Documentation

- [Architecture and compatibility](docs/architecture/FOUNDATION.md)
- [Business specification](docs/business/MVP.md)
- [Data contracts](contracts/README.md)
- [Parallel delivery and acceptance](docs/operations/DATA-02A.md)
- [Roadmap](ROADMAP.md)

## Português

Projeto independente de Engenharia de Dados para portfólio profissional. Integração planejada de fontes industriais sintéticas, processamento incremental com Spark e Delta, qualidade, histórico e consumo analítico. O candidato W05 comprova a migração de 47 tabelas e a reconstrução nativa de 25 tabelas Gold no Databricks Serverless; a reexecução das 72 tabelas foi homologada, sem novas tabelas ou alterações de versão. [Especificação empresarial](docs/business/MVP.md).

MIT — see [LICENSE](LICENSE).
