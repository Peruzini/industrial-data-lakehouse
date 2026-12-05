"""Grain-safe Spark aggregation of production, targets, costs and budgets."""
from pyspark.sql import functions as F, Window

PROD = ["site_id", "process_id", "shift_start", "measurement_basis"]
COST = ["site_id", "cost_center_id", "month", "currency"]


def unique(frame, keys):
    if frame.groupBy(*keys).count().where("count > 1").take(1):
        raise ValueError("duplicate business grain")


def approved(frame, keys, cutoff):
    eligible = frame.where(F.col("approved_at") <= F.to_timestamp(F.lit(cutoff)))
    unique(eligible, keys + ["plan_version"])
    return (eligible.withColumn("_rn", F.row_number().over(
        Window.partitionBy(*keys).orderBy(F.col("plan_version").desc())))
        .where("_rn = 1").drop("_rn"))


def production_performance(actual, targets, cutoff):
    unique(actual, PROD)
    current = approved(targets, PROD, cutoff).select(*PROD, "target_tons", "plan_version")
    baseline = (targets.where(F.col("approved_at") <= F.to_timestamp(F.lit(cutoff)))
                .withColumn("_rn", F.row_number().over(Window.partitionBy(*PROD)
                            .orderBy(F.col("plan_version").asc())))
                .where("_rn = 1").select(*PROD, F.col("target_tons").alias("baseline_tons"),
                                          F.col("plan_version").alias("baseline_version")))
    joined = actual.select(*PROD, "produced_tons", "operating_minutes").join(
        current, PROD, "full").join(baseline, PROD, "left")
    return (joined.withColumn("operational_date", F.to_date(
        F.from_utc_timestamp("shift_start", "America/Sao_Paulo")))
        .withColumn("matched", F.col("produced_tons").isNotNull() & F.col("target_tons").isNotNull())
        .withColumn("match_status", F.when(F.col("produced_tons").isNull(), "MISSING_ACTUAL")
                    .when(F.col("target_tons").isNull(), "MISSING_TARGET").otherwise("MATCHED"))
        .withColumn("effective_hours", F.col("operating_minutes") / F.lit(60))
        .withColumn("productivity_tph", F.when(F.col("operating_minutes") > 0,
                    F.col("produced_tons") * 60 / F.col("operating_minutes")))
        .withColumn("variance_tons", F.col("produced_tons") - F.col("target_tons"))
        .withColumn("adherence", F.when(F.col("target_tons") > 0,
                                      F.col("produced_tons") / F.col("target_tons"))))


def executive_operations(performance):
    grain = ["site_id", "operational_date", "process_id", "measurement_basis"]
    frame = performance.groupBy(*grain).agg(
        F.sum("produced_tons").alias("actual_tons"),
        F.sum("target_tons").alias("target_tons"),
        F.sum("baseline_tons").alias("baseline_tons"),
        F.sum("operating_minutes").alias("operating_minutes"),
        F.count("produced_tons").alias("actual_shifts"),
        F.sum(F.when(~F.col("matched"), 1).otherwise(0)).alias("unmatched_shifts"),
        F.count("*").alias("shift_rows"))
    return (frame.withColumn("coverage_complete", F.col("unmatched_shifts") == 0)
            .withColumn("productivity_tph", F.when((F.col("actual_shifts") == F.col("shift_rows"))
                        & (F.col("operating_minutes") > 0),
                        F.col("actual_tons") * 60 / F.col("operating_minutes")))
            .withColumn("variance_tons", F.when(F.col("unmatched_shifts") == 0,
                  F.col("actual_tons") - F.col("target_tons")))
            .withColumn("adherence", F.when((F.col("unmatched_shifts") == 0)
                        & (F.col("target_tons") > 0), F.col("actual_tons") / F.col("target_tons"))))


def operating_costs(costs, budgets, cutoff):
    unique(costs, ["transaction_id"])
    actual = (costs.withColumn("month", F.trunc("posting_date", "month"))
              .groupBy(*COST).agg(F.sum("amount").alias("actual_cost"),
                                  F.count("*").alias("posting_count")))
    target = approved(budgets, COST, cutoff).select(*COST, F.col("amount").alias("budget_cost"))
    return (actual.join(target, COST, "full")
            .withColumn("match_status", F.when(F.col("actual_cost").isNull(), "MISSING_ACTUAL")
                        .when(F.col("budget_cost").isNull(), "MISSING_BUDGET").otherwise("MATCHED"))
            .withColumn("budget_variance", F.col("actual_cost") - F.col("budget_cost"))
            .withColumn("cost_per_ton", F.lit(None).cast("decimal(18,4)"))
            .withColumn("cost_per_ton_reason", F.lit("NO_PROCESS_ALLOCATION")))
