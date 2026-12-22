"""Silver transformations in PySpark.

Each function mirrors the pure-Python rules in ``quality.py`` /
``transforms.py``: cast types, trim/lower-case strings, de-duplicate to the
latest version per key, split valid vs quarantined rows with the failed
rule names attached. Keep the two in sync — the Python version is the
tested specification, this is the scaled execution.
"""

from __future__ import annotations

from typing import Any


def _dedupe_latest(df: Any, key: str, order_by: str = "updated_at") -> Any:
    """One row per key, latest ``order_by`` wins (window function)."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    window = Window.partitionBy(key).orderBy(F.col(order_by).desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def cleanse_policies(bronze_df: Any) -> tuple[Any, Any]:
    """Return (valid_silver_df, quarantine_df) for policies."""
    from pyspark.sql import functions as F

    typed = bronze_df.select(
        F.trim("policy_id").alias("policy_id"),
        F.trim("customer_id").alias("customer_id"),
        F.lower(F.trim("product")).alias("product"),
        F.lower(F.trim("region")).alias("region"),
        F.to_date("inception_date").alias("inception_date"),
        F.to_date("expiry_date").alias("expiry_date"),
        F.col("premium_gbp").cast("decimal(12,2)").alias("premium_gbp"),
        F.lower(F.trim("status")).alias("status"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
    )
    deduped = _dedupe_latest(typed, "policy_id")

    # Build the violation list in SQL expressions so quarantine rows explain
    # themselves, exactly like quality.policy_violations().
    violations = F.array_remove(
        F.array(
            F.when(
                F.col("policy_id").isNull() | (F.col("policy_id") == ""),
                "policy_id_missing",
            ),
            F.when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                "customer_id_missing",
            ),
            F.when(
                ~F.col("product").isin("motor", "home", "travel", "pet"),
                "product_not_recognised",
            ),
            F.when(~F.col("status").isin("active", "lapsed", "cancelled"), "status_not_recognised"),
            F.when(
                F.col("premium_gbp").isNull() | (F.col("premium_gbp") <= 0),
                "premium_not_positive",
            ),
            F.when(
                F.col("inception_date").isNull() | F.col("expiry_date").isNull(),
                "policy_dates_unparseable",
            ),
            F.when(F.col("expiry_date") <= F.col("inception_date"), "expiry_not_after_inception"),
        ),
        None,
    )
    checked = deduped.withColumn("_dq_violations", violations)
    valid = (
        checked.filter(F.size("_dq_violations") == 0)
        .drop("_dq_violations")
        .withColumn("inception_month", F.date_format("inception_date", "yyyy-MM"))
        .withColumn("policy_term_days", F.datediff("expiry_date", "inception_date"))
    )
    quarantine = checked.filter(F.size("_dq_violations") > 0)
    return valid, quarantine


def cleanse_claims(bronze_df: Any, silver_policies_df: Any) -> tuple[Any, Any]:
    """Claims, with referential check against valid Silver policy keys."""
    from pyspark.sql import functions as F

    typed = bronze_df.select(
        F.trim("claim_id").alias("claim_id"),
        F.trim("policy_id").alias("policy_id"),
        F.to_date("claim_date").alias("claim_date"),
        F.lower(F.trim("peril")).alias("peril"),
        F.col("claim_amount_gbp").cast("decimal(12,2)").alias("claim_amount_gbp"),
        F.lower(F.trim("status")).alias("status"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
    )
    deduped = _dedupe_latest(typed, "claim_id")
    known = silver_policies_df.select("policy_id").withColumn("_policy_known", F.lit(True))
    joined = deduped.join(known, on="policy_id", how="left")

    violations = F.array_remove(
        F.array(
            F.when(F.col("claim_id").isNull() | (F.col("claim_id") == ""), "claim_id_missing"),
            F.when(F.col("_policy_known").isNull(), "policy_id_not_found"),
            F.when(
                F.col("claim_amount_gbp").isNull() | (F.col("claim_amount_gbp") <= 0),
                "claim_amount_not_positive",
            ),
            F.when(F.col("claim_date").isNull(), "claim_date_unparseable"),
            F.when(~F.col("status").isin("open", "settled", "rejected"), "status_not_recognised"),
        ),
        None,
    )
    checked = joined.withColumn("_dq_violations", violations).drop("_policy_known")
    valid = (
        checked.filter(F.size("_dq_violations") == 0)
        .drop("_dq_violations")
        .withColumn("claim_month", F.date_format("claim_date", "yyyy-MM"))
        .withColumn("is_incurred", F.col("status") != "rejected")
    )
    quarantine = checked.filter(F.size("_dq_violations") > 0)
    return valid, quarantine


def cleanse_payments(bronze_df: Any, silver_policies_df: Any) -> tuple[Any, Any]:
    """Payments, with referential check against valid Silver policy keys."""
    from pyspark.sql import functions as F

    typed = bronze_df.select(
        F.trim("payment_id").alias("payment_id"),
        F.trim("policy_id").alias("policy_id"),
        F.to_date("payment_date").alias("payment_date"),
        F.col("amount_gbp").cast("decimal(12,2)").alias("amount_gbp"),
        F.lower(F.trim("method")).alias("method"),
        F.lower(F.trim("status")).alias("status"),
    )
    deduped = _dedupe_latest(typed, "payment_id", order_by="payment_date")
    known = silver_policies_df.select("policy_id").withColumn("_policy_known", F.lit(True))
    joined = deduped.join(known, on="policy_id", how="left")

    violations = F.array_remove(
        F.array(
            F.when(
                F.col("payment_id").isNull() | (F.col("payment_id") == ""),
                "payment_id_missing",
            ),
            F.when(F.col("_policy_known").isNull(), "policy_id_not_found"),
            F.when(
                F.col("amount_gbp").isNull() | (F.col("amount_gbp") <= 0),
                "amount_not_positive",
            ),
            F.when(F.col("payment_date").isNull(), "payment_date_unparseable"),
            F.when(
                ~F.col("method").isin("direct_debit", "card", "bank_transfer"),
                "method_not_recognised",
            ),
            F.when(
                ~F.col("status").isin("collected", "failed", "refunded"),
                "status_not_recognised",
            ),
        ),
        None,
    )
    checked = joined.withColumn("_dq_violations", violations).drop("_policy_known")
    valid = (
        checked.filter(F.size("_dq_violations") == 0)
        .drop("_dq_violations")
        .withColumn("payment_month", F.date_format("payment_date", "yyyy-MM"))
        .withColumn("is_collected", F.col("status") == "collected")
    )
    quarantine = checked.filter(F.size("_dq_violations") > 0)
    return valid, quarantine
