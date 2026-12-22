"""Gold layer in PySpark: KPI mart + SCD2 policy dimension.

The SQL equivalents live in ``sql/gold_marts.sql`` — same logic, two
surfaces, because real teams have both Spark engineers and SQL analysts.
"""

from __future__ import annotations

from typing import Any


def product_month_kpis(policies: Any, claims: Any, payments: Any) -> Any:
    """Gold mart: one row per (inception_month, product) with headline KPIs."""
    from pyspark.sql import functions as F

    policy_base = policies.groupBy("inception_month", "product").agg(
        F.count("*").alias("policy_count"),
        F.sum("premium_gbp").alias("gross_written_premium_gbp"),
    )
    # Cohort view: claims/payments attributed to the policy's inception month.
    cohort = policies.select(
        "policy_id",
        F.col("inception_month").alias("month"),
        F.col("product").alias("cohort_product"),
    )
    claim_agg = (
        claims.filter(F.col("is_incurred"))
        .join(cohort, on="policy_id")
        .groupBy("month", "cohort_product")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("claim_amount_gbp").alias("incurred_claims_gbp"),
        )
    )
    payment_agg = (
        payments.join(cohort, on="policy_id")
        .groupBy("month", "cohort_product")
        .agg(
            F.sum("amount_gbp").alias("attempted_payments_gbp"),
            F.sum(F.when(F.col("is_collected"), F.col("amount_gbp")).otherwise(0)).alias(
                "collected_payments_gbp"
            ),
        )
    )
    return (
        policy_base.join(
            claim_agg,
            (policy_base.inception_month == claim_agg.month)
            & (policy_base.product == claim_agg.cohort_product),
            "left",
        )
        .join(
            payment_agg,
            (policy_base.inception_month == payment_agg.month)
            & (policy_base.product == payment_agg.cohort_product),
            "left",
        )
        .select(
            F.col("inception_month").alias("month"),
            "product",
            "policy_count",
            F.round("gross_written_premium_gbp", 2).alias("gross_written_premium_gbp"),
            F.coalesce("claim_count", F.lit(0)).alias("claim_count"),
            F.round(F.coalesce("incurred_claims_gbp", F.lit(0)), 2).alias("incurred_claims_gbp"),
            # Loss ratio: the headline. Guard the denominator.
            F.when(
                F.col("gross_written_premium_gbp") > 0,
                F.round(
                    F.coalesce("incurred_claims_gbp", F.lit(0))
                    / F.col("gross_written_premium_gbp"),
                    4,
                ),
            ).alias("loss_ratio"),
            F.round(F.col("claim_count") / F.col("policy_count"), 4).alias("claim_frequency"),
            F.when(
                F.col("attempted_payments_gbp") > 0,
                F.round(F.col("collected_payments_gbp") / F.col("attempted_payments_gbp"), 4),
            ).alias("collection_rate"),
        )
        .orderBy("month", "product")
    )
