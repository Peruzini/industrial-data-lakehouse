# Industrial Data Lakehouse

**End-to-end Industrial Data Engineering & Operational Intelligence**

A reproducible portfolio project for industrial data engineering: heterogeneous sources, PySpark, Delta Lake, Medallion architecture, data quality, historical dimensions, orchestration and analytical consumption.

**Status:** DATA-02A foundation candidate. The smoke test validates a minimal local Delta table, not the complete industrial pipeline. Databricks, Microsoft Fabric, Airflow and Power BI integrations are planned, not deployed.

## Business scenario

Three fictional iron ore mining complexes, 120 assets, production by shift, maintenance, telemetry and operating costs. All records will be deterministic synthetic data; no employer or customer data is used. The MVP targets 4,204,800 potential telemetry readings over 365 days.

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

Projeto independente de Engenharia de Dados para portfólio profissional. Integração planejada de fontes industriais sintéticas, processamento incremental com Spark e Delta, qualidade, histórico e consumo analítico. O candidato inicial implementa somente a fundação técnica; não comprova execução em plataformas gerenciadas. [Especificação empresarial](docs/business/MVP.md).

MIT — see [LICENSE](LICENSE).
