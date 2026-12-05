# Dimensional bus matrix — candidate

Conformed dimensions: date, shift, site, area, process, equipment (SCD2), equipment type, cost center, failure type, maintenance type. Date and shift use America/Sao_Paulo operational dates; source timestamps UTC. Equipment business ID remains stable; surrogate version key resolved as-of event instant via half-open [valid_from, valid_to). One version maximum per instant. Site attribution at event time, not current assignment. Unknown member / late dimension treatment must be explicit and auditable; no many-to-many joins by assumption.

| Fact | Exact grain | Conformed dimensions |
|---|---|---|
| production | site/process/shift/basis | date, shift, site, process |
| target_revision | site/process/shift/basis/plan_version | date, shift, site, process |
| equipment_shift | equipment/shift | date, shift, equipment version, site, equipment type |
| failure | one failure event | date, equipment version, site, failure type |
| downtime | one source interval; derived allocation by asset/shift | date, shift, equipment version, site |
| work_order | one order; separate state history | equipment version, site, maintenance type |
| telemetry | equipment/measurement instant | date, equipment version, site |
| cost | one posting line | date, site, cost center, equipment version optional |
| budget_revision | site/cost center/month/plan version/currency | date, site, cost center |

Targets and budgets are versioned, not additive. Join facts only through aligned aggregate grains. Audit source totals separately. Preserve units and distinct keys. Asset moves within shifts require explicit assignment or split policy before cross-site aggregation. No physical Gold DDL created in this wave.

## Products

| Product | Primary grain | Inputs | Gate |
|---|---|---|---|
| executive_operations | site/day/process/basis | production + selected targets | complete matched grain or explicit missing flag |
| production_performance | site/process/shift/basis | production + targets | nonnegative tons, unique selected revision |
| equipment_reliability | equipment/day | shifts, downtime union, failures, completed repairs | no negative available minutes; eligible counts reconciled |
| maintenance_backlog | order/reference_date | order history, estimates | as-of state and estimate coverage |
| operating_costs | site/cost center/period/currency | cost + approved budget | signed ledger reconciliation; no implicit ton allocation |
| pipeline_health | pipeline/run | run receipts | reconciled terminal counts, success/failure and provenance |

The executive product cannot carry unallocated site-level costs or fleet ratios repeated across processes. Those remain at compatible grains until allocation approved. Pipeline health is technical, not financial. Refresh dependencies: validated Silver -> dimensions as-of -> facts -> products -> product-specific gate. Numeric tolerance and freshness thresholds are not established yet; Q and later Gold wave approve.
