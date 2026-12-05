# Business specification — DATA-01B baseline

TerraNova Mining & Metals is a fictional iron-ore industrial company. Synthetic calendar: 2025-01-01 through 2025-12-31, operational timezone America/Sao_Paulo, three 8-hour shifts from 00:00, 08:00, 16:00. Three sites, each with 20 haul trucks, 5 excavators, 4 loaders, 3 drills, 3 dozers, 2 graders, 2 crushers and 1 screen. No real company data.

| Profile | Sites | Assets | Days | Telemetry minutes | Potential rows |
|---|---:|---:|---:|---:|---:|
| dev | 1 | 20 | 30 | 60 | 14400 |
| mvp | 3 | 120 | 365 | 15 | 4204800 |
| stress | 5 | 300 | 730 | 5 | 63072000 |

These are theoretical maxima, not executed benchmarks.

MVP: production and targets by site/process/shift, equipment shifts, maintenance orders, failure and downtime events, telemetry by asset/timestamp and cost postings. Budget support requires an additional contract. Mineral quality, beneficiation batches, inventory, procurement and ML are later expansions.

## KPI rules

Production sums within a process and measurement basis; never add extraction and processed tonnage. Adherence = actual/target; variance = actual-target. Availability = available/scheduled minutes; utilization = operating/available minutes; consolidate overlapping downtime and split at shift boundaries. MTBF = eligible operating hours/eligible failures; MTTR = active repair hours/completed corrective repairs. Backlog = estimated hours of eligible open orders as of reference date (field to be added before implementation). Cost/unit = eligible signed net cost/corresponding tons, no implicit cost allocation. Fuel and energy ratios require compatible denominators. Zero denominator gives null; aggregates recalculate numerator/denominator. Baseline vs current approved target versions kept distinct.

Gold products: executive operations (site/day/process), production performance (site/process/shift), equipment reliability (equipment/day), maintenance backlog (order/as-of date), operating costs (site/cost center/period), pipeline health (run). Conformed dimensions and as-of equipment history; no fact-to-fact joins that multiply measures.
