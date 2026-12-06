"""Explicit dev schedule denominator and point-in-time site attribution."""
from pyspark.sql import functions as F


def expected_daily(spark, asset_ids, start_date, end_date):
    """For this synthetic scenario all roster assets have three planned shifts/day.

    Missing days remain visible rather than silently disappearing. This is not
    a production shift-plan substitute; a deleted asset's scheduled exposure
    is flagged missing, not converted into downtime.
    """
    if asset_ids.groupBy("equipment_id").count().where("count > 1").take(1):
        raise ValueError("duplicate schedule roster")
    days = spark.sql("SELECT 1").select(F.explode(F.sequence(
        F.to_date(F.lit(start_date)), F.to_date(F.lit(end_date)))).alias("operational_date"))
    return asset_ids.select("equipment_id").crossJoin(days).withColumn("expected_shifts", F.lit(3))


def daily_site(shifts, failures):
    """Require an unambiguous historical site across accepted events per asset/day."""
    s = shifts.select("equipment_id", "site_id", F.to_date(F.from_utc_timestamp(
        "shift_start", "America/Sao_Paulo")).alias("operational_date"))
    f = failures.select("equipment_id", "site_id", F.to_date(F.from_utc_timestamp(
        "occurred_at", "America/Sao_Paulo")).alias("operational_date"))
    sites = s.unionByName(f).distinct()
    if sites.groupBy("equipment_id", "operational_date").count().where("count > 1").take(1):
        raise ValueError("mixed historical site within asset day")
    return sites
