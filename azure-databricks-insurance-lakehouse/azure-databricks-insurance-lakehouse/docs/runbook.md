# Runbook

## Daily flow (as designed)

1. **05:30** ADF Copy activities land source files in ADLS Gen2 (or, in the
   Free Edition demo, CSVs are written to the landing Volume by notebook 01).
2. **06:00** Lakeflow Job runs `spark/pipeline.py`: Bronze append → Silver
   cleanse/DQ/MERGE → Gold KPI mart + SCD2 `dim_policy`.
3. DQ check queries (`sql/data_quality_checks.sql`) run as the second task.

## If the job fails

- **Safe to re-run.** Silver/Gold writes are Delta MERGEs / overwrites of
  aggregates; Bronze is append-only and Silver de-duplicates by key +
  `updated_at`. Re-running the same batch does not duplicate Silver rows.
- Check the failing task's Spark logs first; most failures are landing-path
  or permission issues (Unity Catalog grants / managed identity), not logic.
- Check quarantine counts before re-running blindly: a spike usually means
  the source changed shape (renamed column, new status code), which is a
  data-contract conversation, not a retry.

## If quarantine spikes

1. Run query 1 in `sql/data_quality_checks.sql` — which rule, which entity?
2. Sample quarantined rows; confirm whether source or rule is wrong.
3. Fix at source if possible; only change a DQ rule with steward agreement,
   and add a unit test in `tests/test_quality.py` for the new case.

## Backfill

Re-run the job with `--batch-id <date>` for each missing date, oldest first,
so SCD2 `valid_from` dates stay in order. Bronze history makes this possible
without re-extracting from source.

## Cost notes

- Serverless compute + `availableNow` Auto Loader = pay only while processing.
- Delta `OPTIMIZE` / liquid clustering on Gold marts if query latency matters;
  `VACUUM` on a schedule to bound storage (respecting time-travel retention).
