"""End-to-end Databricks job entry point (Bronze -> Silver -> Gold).

Run as a Lakeflow Jobs spark_python_task (see resources/jobs.yml) or from a
notebook. Parameters arrive as CLI args / job parameters — never hard-coded
paths or secrets.

    python -m insurance_lakehouse.spark.pipeline \
        --catalog insurance_dev --landing-path /Volumes/insurance_dev/bronze/landing \
        --batch-id 2026-01-15
"""

from __future__ import annotations

import argparse
from typing import Any

from ..config import LakehouseConfig
from . import bronze, gold, merge, silver


def run(spark: Any, config: LakehouseConfig, batch_id: str) -> dict[str, int]:
    counts: dict[str, int] = {}

    # 1) Bronze: land raw files, append-only.
    for entity in ("policies", "claims", "payments"):
        counts[f"bronze_{entity}"] = bronze.ingest_csv_to_bronze(
            spark,
            source_path=f"{config.landing_path}/{entity}/",
            target_table=config.table("bronze", entity),
            batch_id=batch_id,
        )

    # 2) Silver: cleanse + DQ split. Valid rows MERGE (idempotent);
    #    invalid rows append to quarantine with their failed rules.
    bronze_policies = spark.table(config.table("bronze", "policies"))
    valid_policies, bad_policies = silver.cleanse_policies(bronze_policies)
    merge.merge_upsert(spark, valid_policies, config.table("silver", "policies"), "policy_id")
    bad_policies.write.format("delta").mode("append").saveAsTable(
        config.table("quarantine", "policies")
    )
    counts["quarantine_policies"] = bad_policies.count()

    silver_policies = spark.table(config.table("silver", "policies"))
    for entity, cleanse, key in (
        ("claims", silver.cleanse_claims, "claim_id"),
        ("payments", silver.cleanse_payments, "payment_id"),
    ):
        valid, bad = cleanse(spark.table(config.table("bronze", entity)), silver_policies)
        merge.merge_upsert(spark, valid, config.table("silver", entity), key)
        bad.write.format("delta").mode("append").saveAsTable(
            config.table("quarantine", entity)
        )
        counts[f"quarantine_{entity}"] = bad.count()

    # 3) Gold: KPI mart (full refresh of an aggregate is cheap and simple;
    #    switch to MERGE by month+product when volume demands it) and the
    #    SCD2 policy dimension.
    kpi_df = gold.product_month_kpis(
        silver_policies,
        spark.table(config.table("silver", "claims")),
        spark.table(config.table("silver", "payments")),
    )
    kpi_df.write.format("delta").mode("overwrite").saveAsTable(
        config.table("gold", "product_month_kpis")
    )
    counts["gold_kpi_rows"] = kpi_df.count()

    dim_source = merge.add_row_hash(silver_policies)
    dim_source.createOrReplaceTempView("dim_policy_source")
    dim_table = config.table("gold", "dim_policy")
    if not spark.catalog.tableExists(dim_table):
        (
            dim_source.withColumn("valid_from", _lit_date(batch_id))
            .withColumn("valid_to", _null_date())
            .withColumn("is_current", _lit_true())
            .write.format("delta")
            .saveAsTable(dim_table)
        )
    else:
        for statement in merge.scd2_merge_sql(dim_table, "dim_policy_source", batch_id).split(";"):
            if statement.strip():
                spark.sql(statement)
    return counts


def _lit_date(value: str):
    from pyspark.sql import functions as F

    return F.to_date(F.lit(value))


def _null_date():
    from pyspark.sql import functions as F

    return F.lit(None).cast("date")


def _lit_true():
    from pyspark.sql import functions as F

    return F.lit(True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default=None)
    parser.add_argument("--landing-path", default=None)
    parser.add_argument("--batch-id", required=True, help="Run date, e.g. 2026-01-15")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession

    config = LakehouseConfig.from_env()
    if args.catalog:
        config = LakehouseConfig(**{**config.__dict__, "catalog": args.catalog})
    if args.landing_path:
        config = LakehouseConfig(**{**config.__dict__, "landing_path": args.landing_path})

    spark = SparkSession.active() or SparkSession.builder.getOrCreate()
    print(run(spark, config, args.batch_id))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
