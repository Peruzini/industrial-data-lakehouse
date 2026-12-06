# Fabric Python notebook cell source; copy into a notebook with a schema-enabled default Lakehouse.
# Supply a dedicated existing free-trial workspace and the exact W05 Git source modules.
# Explicitly edit these values after checking capacity. No creation or paid activation here.
TRIAL_ACTIVE = False
SCHEMA_ENABLED = False
EXECUTE = False
LAKEHOUSE = "industrial_lakehouse"
SCHEMA = "industrial_dev"
RUN_KEY = "w05_smoke"

# Cell 2
import json

from industrial_lakehouse.platforms.fabric import fabric_target, plan
from industrial_lakehouse.platforms.managed_delta import publish_snapshot

if not EXECUTE:
    raise ValueError("Confirm eligible free trial and default Lakehouse before executing")
target_plan = plan(LAKEHOUSE, SCHEMA, ["bronze/platform_smoke"], RUN_KEY,
                   trial_active=TRIAL_ACTIVE, schema_enabled=SCHEMA_ENABLED)
parts = fabric_target(LAKEHOUSE, SCHEMA, "bronze", "platform_smoke", RUN_KEY)
frame = spark.sql("SELECT 1 AS id, CAST(12.34 AS DECIMAL(12,2)) AS amount, "
                  "DATE '2025-01-01' AS operational_date, CAST(NULL AS STRING) AS note")
evidence = publish_snapshot(spark, parts, frame, replay=True)
print("W05_FABRIC_SMOKE=" + json.dumps(dict(evidence, spark_version=spark.version,
                                             scope="named_delta_smoke", plan=target_plan),
                                       sort_keys=True))
