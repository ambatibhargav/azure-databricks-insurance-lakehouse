"""Delta Lake MERGE: idempotent upserts and SCD2 dimension maintenance.

Delta MERGE is what makes the pipeline safely re-runnable: run the same
batch twice and the tables do not change the second time. That property —
idempotency — is the difference between a demo notebook and a pipeline you
can put on a schedule with retries.
"""

from __future__ import annotations

from typing import Any


def merge_upsert(spark: Any, source_df: Any, target_table: str, key: str) -> None:
    """MERGE source into target on ``key`` (update matched, insert new).

    Creates the target table on first run. Used for Silver claims/payments
    and Gold marts where history is kept in Bronze, not in the target.
    """
    from delta.tables import DeltaTable

    if not spark.catalog.tableExists(target_table):
        source_df.write.format("delta").saveAsTable(target_table)
        return
    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(source_df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def scd2_merge_sql(
    target_table: str, source_view: str, effective_date: str, key: str = "policy_id"
) -> str:
    """SQL for the SCD2 MERGE into dim_policy (see scd2.py for the spec).

    Two-step pattern, the standard Delta approach:
      1. MERGE closes current rows whose tracked-attribute hash changed.
      2. INSERT adds the new current version for changed + brand-new keys.
    ``_row_hash`` is sha2 over the tracked attributes, computed in the
    source view. valid_to is exclusive.
    """
    return f"""
-- Step 1: close changed current versions
MERGE INTO {target_table} AS t
USING {source_view} AS s
ON t.{key} = s.{key} AND t.is_current = true
WHEN MATCHED AND t._row_hash <> s._row_hash THEN
  UPDATE SET t.valid_to = DATE '{effective_date}', t.is_current = false;

-- Step 2: insert new versions for new or changed keys
INSERT INTO {target_table}
SELECT s.*, DATE '{effective_date}' AS valid_from, NULL AS valid_to, true AS is_current
FROM {source_view} AS s
LEFT JOIN {target_table} AS t
  ON t.{key} = s.{key} AND t.is_current = true
WHERE t.{key} IS NULL;
""".strip()


def add_row_hash(
    df: Any,
    attributes: tuple[str, ...] = ("product", "region", "premium_gbp", "status"),
) -> Any:
    """Add ``_row_hash`` (sha2 of tracked attributes) for SCD2 change detection."""
    from pyspark.sql import functions as F

    parts = [F.coalesce(F.col(a).cast("string"), F.lit("")) for a in attributes]
    joined = F.concat_ws("||", *parts)
    return df.withColumn("_row_hash", F.sha2(joined, 256))
