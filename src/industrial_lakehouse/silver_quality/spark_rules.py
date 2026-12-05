"""Spark executor-side row validation using the common rule implementation."""
import json

from pyspark.sql import functions as F, types as T

from industrial_lakehouse.silver_quality.domain import validate_domain
from industrial_lakehouse.silver_quality.rules import validate_snapshot


def classify_rows(frame, specs):
    """Returns original Bronze rows with deterministic DQ reasons.

    JSON payloads only; typed CSV normalization is D's boundary. This is
    row-local validation, not distributed FK/dependency propagation.
    """
    def reasons(entity, raw):
        if entity not in specs:
            return ["DQ_UNKNOWN_ENTITY"]
        try:
            row = json.loads(raw)
        except (TypeError, ValueError):
            return ["DQ_MALFORMED_JSON"]
        errors = validate_snapshot(row, specs[entity])
        return errors or validate_domain(entity, row)

    check = F.udf(reasons, T.ArrayType(T.StringType(), containsNull=False))
    return frame.withColumn("dq_reasons", check("entity", "raw_text"))
