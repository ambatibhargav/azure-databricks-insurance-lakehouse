"""Bronze ingestion: land raw files into Delta, unchanged, with metadata.

Bronze rules:
  * Never transform business fields — Bronze is the replayable source of truth.
  * Add ingestion metadata (_ingested_at, _source_file, _batch_id) so any
    Silver row can be traced back to the file it came from (lineage).
  * Append-only. Re-deliveries are handled in Silver by de-duplication,
    not by deleting Bronze history.
"""

from __future__ import annotations

from typing import Any


def ingest_csv_to_bronze(
    spark: Any, source_path: str, target_table: str, batch_id: str
) -> int:
    """Read CSVs from the landing zone and append them to a Bronze Delta table.

    Returns the number of rows ingested. In production this is typically
    replaced by Auto Loader (``cloudFiles``) for incremental file discovery;
    the explicit batch read keeps the Free Edition demo simple.
    """
    from pyspark.sql import functions as F

    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # Bronze keeps everything as string
        .csv(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(batch_id))
    )
    count = raw.count()
    (
        raw.write.format("delta")
        .mode("append")
        .option("mergeSchema", True)
        .saveAsTable(target_table)
    )
    return count


def auto_loader_stream(spark: Any, source_path: str, target_table: str, checkpoint: str):
    """Production variant: Auto Loader incremental ingestion (template).

    ``availableNow`` trigger = process everything currently landed, then stop
    — the cost-friendly pattern for a daily batch job on serverless compute.
    """
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
        .option("header", True)
        .load(source_path)
    )
    return (
        stream.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(target_table)
    )
