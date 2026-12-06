# Fabric notebook cell source. Attach an existing schema-enabled default Lakehouse.
# Make the integrated source modules available in the notebook environment first.
from pathlib import Path
import json

from industrial_lakehouse.platforms.controls import authorize_plan
from industrial_lakehouse.platforms.fabric import plan
from industrial_lakehouse.platforms.portable_snapshot import import_release

EXECUTE = False
TRIAL_ACTIVE = False
SCHEMA_ENABLED = False
LAKEHOUSE = "industrial_lakehouse"
SCHEMA = "industrial_dev"
PACKAGE_RELATIVE = "Files/industrial_w05/q04-snapshot"
MANIFEST_SHA256 = ""
MIGRATION_KEY = "q04_migrated"
REPLAY = False

if not EXECUTE:
    raise ValueError("Confirm actual free trial capacity and default Lakehouse")
authorize_plan("fabric", "ACTIVE_TRIAL", "TRIAL_CAPACITY", synthetic_only=True,
               paid_resources=False, operator_confirmed=TRIAL_ACTIVE)
package = Path("/lakehouse/default") / PACKAGE_RELATIVE
manifest = json.loads((package / "snapshot-manifest.json").read_text())
plan(LAKEHOUSE, SCHEMA, [r["layer"] + "/" + r["dataset"] for r in manifest["tables"]],
     MIGRATION_KEY, trial_active=TRIAL_ACTIVE, schema_enabled=SCHEMA_ENABLED)
spark.conf.set("spark.sql.session.timeZone", "UTC")
report = import_release(spark, package, PACKAGE_RELATIVE, (SCHEMA,), MIGRATION_KEY,
                        MANIFEST_SHA256, replay=REPLAY)
(package.parent / (MIGRATION_KEY + "-migration.json")).write_text(json.dumps(report, indent=2))
print("W05_FABRIC_MIGRATION=" + json.dumps(report, sort_keys=True))
