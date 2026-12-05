# Business semantic policies — Wave 01 candidate

## Time and asset assignment
Resolve equipment history against source event time, not ingestion time. SCD2 validity is half-open. No overlapping versions; absent/ambiguous matches fail the affected product gate and are counted. For equipment shifts, MVP requires a stable site assignment for the whole shift; mid-shift transfer is an explicit exception requiring segmented facts in a later wave, never arbitrarily assigned. Site totals for events use event-time attribution. Date dimensions use local operational calendar.

## Targets and budgets
A selected revision must be approved by the as-of cutoff; select highest approved monotonic version, reject duplicate highest version. Preserve baseline separately. No wet/dry conversion without a measured factor and declared policy. Unmatched actual or target is a missing-match exception, not zero.

## Maintenance
Eligible MTBF events are distinct corrective failures with an explicit eligibility flag. Count occurrence within the reporting interval; exposure is effective operating time in that interval. MTTR counts eligible completed repair events (not work order rows when multiple interventions share a repair). Until repair-event grain and active minutes are defined, publish neither a fabricated MTTR nor an implied zero. Backlog is estimated remaining labor at cutoff; historical order states required. Unknown estimates reported separately.

## Costs
Keep signed posting ledger, original/reversal lineage and currency. Budget revision aligned to site/cost center/period/currency. No allocation to process or equipment without a source mapping or approved rule. Cost per ton and energy/fuel intensities unavailable at incompatible grain. Costs cannot be repeated across process rows.

## Gold product gates
Hard fail on duplicate business grain, overlapping dimension version, invalid additive measure, ambiguous revision, unsupported currency/basis mixing or unmatched critical dimension. Missing optional measures represented as null with reason and coverage counts. Reconcile additive amounts exactly at declared decimal precision. Freshness reported as actual timestamp/lag; SLA thresholds await measurement. Product-specific gates permit unaffected products to proceed, without claiming cross-table atomicity. Q to approve with D source fields. No production implementation in this wave.
