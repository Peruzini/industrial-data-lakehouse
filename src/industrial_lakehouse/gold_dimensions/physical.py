"""Physical conformed model over a pinned set of typed Silver frames."""
from pyspark.sql import functions as F

from industrial_lakehouse.gold_dimensions.model import equipment_as_of, keyed, operational_date

STATIC = {
    "site": ["site_id"], "area": ["area_id"], "process": ["process_id"],
    "shift": ["shift_id"], "equipment_type": ["equipment_type"],
    "cost_center": ["site_id", "cost_center_id"], "failure_type": ["failure_type_id"],
    "maintenance_type": ["maintenance_type"],
}
FACTS = {
    "production": ("production_shift", ["site_id", "process_id", "shift_start", "measurement_basis"], "shift_start"),
    "target_revision": ("production_target", ["site_id", "process_id", "shift_start", "measurement_basis", "plan_version"], "shift_start"),
    "equipment_shift": ("equipment_shift", ["equipment_id", "shift_start"], "shift_start"),
    "failure": ("failure_event", ["failure_event_id"], "occurred_at"),
    "downtime": ("downtime_event", ["downtime_event_id"], "start_at"),
    "work_order": ("work_order", ["work_order_id"], "opened_at"),
    "telemetry": ("telemetry_reading", ["equipment_id", "event_timestamp"], "event_timestamp"),
    "cost": ("cost_transaction", ["transaction_id"], "posting_date"),
    "budget_revision": ("operating_budget", ["site_id", "cost_center_id", "month", "currency", "plan_version"], "month"),
}


def attach(frame, dimension, keys, sk):
    lookup = dimension.select(*keys, sk)
    result = frame.join(lookup, keys, "left")
    if result.where(F.col(sk).isNull()).take(1):
        raise ValueError("missing dimension: " + sk)
    return result


def build_dimensions(spark, inputs, start_date, end_date):
    dims = {"dim_" + name: keyed(inputs[name], keys, name + "_sk")
            for name, keys in STATIC.items()}
    dates = spark.sql("SELECT 1").select(F.explode(F.sequence(
        F.to_date(F.lit(start_date)), F.to_date(F.lit(end_date)))).alias("operational_date"))
    dims["dim_date"] = keyed(dates.withColumn("year", F.year("operational_date"))
                             .withColumn("month_number", F.month("operational_date"))
                             .withColumn("day_of_month", F.dayofmonth("operational_date")),
                             ["operational_date"], "date_sk")
    history = inputs["equipment_history"]
    static = inputs["equipment"].select("equipment_id", "equipment_type", "manufacturer",
                                         "model", "capacity_unit")
    if static.groupBy("equipment_id").count().where("count != 1").take(1):
        raise ValueError("ambiguous equipment snapshot")
    equipment = (history.withColumnRenamed("asset_id", "equipment_id")
                 .withColumnRenamed("version_id", "equipment_sk")
                 .withColumn("site_id", F.get_json_object("values_json", "$.site_id"))
                 .withColumn("criticality", F.get_json_object("values_json", "$.criticality"))
                 .withColumn("status", F.get_json_object("values_json", "$.status"))
                 .join(static, "equipment_id", "left"))
    if equipment.where("equipment_type IS NULL").take(1):
        raise ValueError("missing equipment static attributes")
    equipment = attach(equipment, dims["dim_site"], ["site_id"], "site_sk")
    equipment = attach(equipment, dims["dim_equipment_type"], ["equipment_type"],
                       "equipment_type_sk")
    if equipment.groupBy("equipment_sk").count().where("count != 1").take(1):
        raise ValueError("duplicate history version")
    dims["dim_equipment"] = equipment
    return dims


def build_facts(inputs, dims):
    result = {}
    for name, (entity, keys, clock) in FACTS.items():
        frame = inputs[entity]
        if clock in {"posting_date", "month"}:
            frame = frame.withColumn("operational_date", F.col(clock))
        else:
            frame = frame.withColumn("operational_date", operational_date(clock))
        frame = attach(frame, dims["dim_date"], ["operational_date"], "date_sk")
        if "equipment_id" in frame.columns:
            history = inputs["equipment_history"]
            if name == "cost":
                linked = frame.where("equipment_id IS NOT NULL").withColumn(
                    "_at", F.to_utc_timestamp(F.col("posting_date").cast("timestamp"),
                                             "America/Sao_Paulo"))
                linked = equipment_as_of(linked, history, instant="_at").drop("_at")
                if linked.where("site_id != historical_site_id").take(1):
                    raise ValueError("cost site mismatch")
                frame = linked.unionByName(frame.where("equipment_id IS NULL")
                                            .withColumn("equipment_sk", F.lit(None).cast("string"))
                                            .withColumn("historical_site_id", F.lit(None).cast("string")))
            else:
                frame = equipment_as_of(frame, history, instant=clock).withColumn(
                    "site_id", F.col("historical_site_id"))
                if name == "equipment_shift":
                    versions = history.select(F.col("version_id").alias("equipment_sk"), "valid_to")
                    if frame.join(versions, "equipment_sk").where(
                        "valid_to IS NOT NULL AND shift_start + INTERVAL 8 HOURS > valid_to"
                    ).take(1):
                        raise ValueError("shift spans equipment version")
            # Equipment type key follows the pinned dimension, not latest site.
            frame = frame.join(dims["dim_equipment"].select("equipment_sk", "equipment_type_sk"),
                               "equipment_sk", "left")
        for dim, fields in STATIC.items():
            if set(fields) <= set(frame.columns) and dim != "equipment_type":
                frame = attach(frame, dims["dim_" + dim], fields, dim + "_sk")
        if clock == "shift_start":
            frame = frame.withColumn("shift_id", F.hour(F.from_utc_timestamp(
                "shift_start", "America/Sao_Paulo")).cast("string"))
            frame = attach(frame, dims["dim_shift"], ["shift_id"], "shift_sk")
        result["fact_" + name] = keyed(frame, keys, "fact_sk")
    return result
