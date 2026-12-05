# Front B — Business semantic design (DATA-02B-B)

Branch: feature/data-02b-b-business. Ownership: docs/business/wave-01/**, docs/data-model/**, sql/specs/**, tests/business/**, tests/fixtures/business/**. Existing docs/business/MVP.md shared baseline; propose corrections to Q, no direct modifications to E/D code.

B1: formal dimension/fact bus matrix, surrogate vs natural keys and exact grain, site/equipment as-of joins, process/basis and currency units. Document unknown members and late dimensions.
B2: KPI catalog for production, adherence, variance, availability/utilization, MTBF, MTTR, backlog, signed costs, budget variance and fuel/energy. Include eligibility, aggregation, exclusions, numerator/denominator and source gaps; no invented allocations. Document source-field changes for D/Q.
B3: six Gold data product specifications with primary keys, input lineage, refresh dependencies and publication quality thresholds. Keep pipeline health distinct from operational business marts.
B4: independent fixture/oracle with known expected outputs for overlap union, shift splits, null ratios, weighted ratios, revisions, reversal costs and mismatched grain rejection. Test oracle and fixture arithmetic only; no claim production pipeline passed. Handoff to Q; Power BI visuals deferred.
