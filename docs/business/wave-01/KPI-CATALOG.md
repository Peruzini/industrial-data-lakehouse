# KPI catalog — Wave 01 candidate

Business semantic contract C4; independent expected-result fixtures, not production Spark calculations. All ratios aggregate numerators and denominators first; null for zero denominator. Use Decimal for financial values and measured tonnage, preserve source basis/units and eligibility. No mixing extraction and crushing, wet/dry or currency without explicit conversions.

| Metric | Numerator | Denominator / eligibility | Grain and exclusions |
|---|---|---|---|
| Actual production | produced_tons | none | site/process/shift/basis, only validated fact |
| Production adherence | actual tons | approved target tons | same site/process/shift/basis; one approved revision as-of cutoff |
| Production variance | actual minus target | none | matched basis and grain; unmatched not zero |
| Productivity | produced tons | effective process hours | same process, not summed fleet hours |
| Availability | scheduled minus union of eligible downtime | scheduled minutes | asset/shift; overlap consolidated, clipped at shift boundary |
| Utilization | operating minutes | available minutes | operating <= available; no imputing invalid durations |
| MTBF | operating hours | eligible distinct failures | asset and period; no failures = null |
| MTTR | active repair minutes / 60 | completed eligible corrective repairs | active repair != elapsed work order duration or labor hours |
| Backlog | estimated remaining labor hours | none | open eligible order as of cutoff; historical state required |
| Operating cost | signed postings and reversals | none | currency, site/cost center, posting date; no double counting |
| Cost per ton | eligible process-linked cost | matching production tons | allocation rules must be explicit; not available otherwise |
| Budget variance | actual cost minus approved budget | none | comparable period/site/cost center/currency; one revision |
| Fuel intensity | eligible liters | matching tons | equipment/process mapping required; null when missing |
| Energy intensity | eligible kWh | matching tons | equipment/process mapping required; null when missing |

## Open source gaps for D/Q

- Production target needs measurement_basis and explicit approval/revision ordering.
- Work orders need estimated remaining labor hours or estimate/completion history; active repair duration and corrective eligibility separate from labor hours.
- Failure and downtime require separate stable IDs, validity and event ordering; downtime reason policy must distinguish scheduled exclusions.
- Cost and budget require comparable cost-center mapping, revision and reversal traceability. No invented allocation or budget.
- Asset and dimension changes require valid-time and sequence policies for historical joins. Unknown keys are recorded and quarantined or mapped by explicit policy; never silently drop fact records.

Gold metric definitions require approval in DATA-Q01 and production implementation in later waves.
