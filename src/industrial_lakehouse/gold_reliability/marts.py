"""Bounded Spark reliability metrics and explicit backlog eligibility."""
from pyspark.sql import Window, functions as F


def downtime_union(shifts, downtime):
    """Clip downtime to each accepted shift, merge overlapping intervals.

    Open-ended intervals fail closed: no assumption of recovery time.
    """
    if downtime.where("end_at IS NULL OR end_at <= start_at").take(1):
        raise ValueError("unresolved downtime interval")
    s = shifts.select("equipment_id", "shift_start").withColumn(
        "shift_end", F.col("shift_start") + F.expr("INTERVAL 8 HOURS")).alias("s")
    d = downtime.alias("d")
    clipped = s.join(d, (F.col("s.equipment_id") == F.col("d.equipment_id"))
                     & (F.col("d.start_at") < F.col("s.shift_end"))
                     & (F.col("d.end_at") > F.col("s.shift_start")), "inner").select(
        F.col("s.equipment_id").alias("equipment_id"), F.col("s.shift_start").alias("shift_start"),
        F.greatest("s.shift_start", "d.start_at").alias("a"),
        F.least("s.shift_end", "d.end_at").alias("b"))
    group = Window.partitionBy("equipment_id", "shift_start").orderBy("a", "b")
    prior = F.max("b").over(group.rowsBetween(Window.unboundedPreceding, -1))
    islands = clipped.withColumn("new", F.when(prior.isNull() | (F.col("a") > prior), 1)
                                 .otherwise(0)).withColumn("island", F.sum("new").over(
                                     group.rowsBetween(Window.unboundedPreceding, 0)))
    union = islands.groupBy("equipment_id", "shift_start", "island").agg(
        F.min("a").alias("a"), F.max("b").alias("b"))
    return union.groupBy("equipment_id", "shift_start").agg(
        F.sum((F.col("b").cast("long") - F.col("a").cast("long")) / 60)
        .alias("downtime_minutes"))


def reliability(shifts, downtime, failures, expected_days=None):
    if shifts.groupBy("equipment_id", "shift_start").count().where("count > 1").take(1):
        raise ValueError("duplicate shift")
    union = downtime_union(shifts, downtime)
    frame = shifts.join(union, ["equipment_id", "shift_start"], "left").fillna(
        {"downtime_minutes": 0}).withColumn(
        "available_minutes", F.col("scheduled_minutes") - F.col("downtime_minutes"))
    if frame.where("available_minutes < 0 OR operating_minutes > available_minutes").take(1):
        raise ValueError("inconsistent exposure")
    frame = frame.withColumn("operational_date", F.to_date(
        F.from_utc_timestamp("shift_start", "America/Sao_Paulo")))
    days = frame.groupBy("equipment_id", "operational_date").agg(
        F.sum("scheduled_minutes").alias("scheduled_minutes"),
        F.sum("available_minutes").alias("available_minutes"),
        F.sum("operating_minutes").alias("operating_minutes"),
        F.count("*").alias("accepted_shifts"))
    events = failures.where("eligible_for_mtbf").withColumn("operational_date", F.to_date(
        F.from_utc_timestamp("occurred_at", "America/Sao_Paulo"))).groupBy(
            "equipment_id", "operational_date").agg(
        F.countDistinct("failure_event_id").alias("eligible_failures"))
    result = days.join(events, ["equipment_id", "operational_date"], "full").fillna(
        {"eligible_failures": 0, "accepted_shifts": 0})
    if expected_days is not None:
        if expected_days.groupBy("equipment_id", "operational_date").count().where("count > 1").take(1):
            raise ValueError("duplicate expected equipment day")
        result = expected_days.join(result, ["equipment_id", "operational_date"], "full").fillna(
            {"accepted_shifts": 0, "eligible_failures": 0})
    else:
        result = result.withColumn("expected_shifts", F.lit(3))
    result = result.withColumn("missing_shifts", F.col("expected_shifts") - F.col("accepted_shifts"))
    if result.where("missing_shifts < 0 OR expected_shifts IS NULL").take(1):
        raise ValueError("unexpected shift exposure")
    complete = (F.col("missing_shifts") == 0) & (F.col("expected_shifts") > 0)
    return (result.withColumn("coverage_complete", complete)
            .withColumn("availability", F.when(complete & (F.col("scheduled_minutes") > 0),
                        F.col("available_minutes") / F.col("scheduled_minutes")))
            .withColumn("utilization", F.when(complete & (F.col("available_minutes") > 0),
                        F.col("operating_minutes") / F.col("available_minutes")))
            .withColumn("mtbf_hours", F.when(complete & (F.col("eligible_failures") > 0),
                        F.col("operating_minutes") / 60 / F.col("eligible_failures")))
            .withColumn("coverage_reason", F.when(F.col("expected_shifts") == 0, "NO_SCHEDULED_EXPOSURE")
                        .when(~complete, "INCOMPLETE_SHIFT_COVERAGE").otherwise("COMPLETE"))
            .withColumn("mttr_hours", F.lit(None).cast("double"))
            .withColumn("mttr_reason", F.lit("REPAIR_EVENT_GRAIN_UNAVAILABLE")))


def maintenance_backlog(orders, reference_date):
    """Current source snapshot only, not a historical as-of reconstruction."""
    return (orders.select("work_order_id", "equipment_id", "status")
            .withColumn("reference_date", F.to_date(F.lit(reference_date)))
            .withColumn("is_open", F.col("status").isin("OPEN", "IN_PROGRESS"))
            .withColumn("remaining_labor_hours", F.when(~F.col("is_open"),
                        F.lit(0)).otherwise(F.lit(None)).cast("decimal(18,3)"))
            .withColumn("eligibility_reason", F.when(F.col("is_open"),
                        F.lit("REMAINING_ESTIMATE_UNAVAILABLE")).otherwise(F.lit("NOT_OPEN"))))
