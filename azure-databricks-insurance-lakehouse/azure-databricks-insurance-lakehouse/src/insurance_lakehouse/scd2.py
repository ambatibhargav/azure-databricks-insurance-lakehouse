"""Slowly Changing Dimension Type 2 (SCD2) + idempotent upsert logic.

Why SCD2 for policies? A policy's status/premium changes over its life
(active -> lapsed, mid-term premium adjustment). Analysts need both
"what is true now" and "what was true when that claim happened", so Gold
keeps a versioned ``dim_policy`` instead of overwriting history.

The Delta implementation (``spark/merge.py``) expresses exactly this logic
as a ``MERGE INTO``; this module is the testable specification of it.
"""

from __future__ import annotations

import hashlib
import json

# Attributes whose change creates a new dimension version.
TRACKED_ATTRIBUTES = ("product", "region", "premium_gbp", "status")


def row_hash(row: dict, attributes: tuple[str, ...] = TRACKED_ATTRIBUTES) -> str:
    """Stable hash of tracked attributes — cheap change detection in a MERGE."""
    payload = json.dumps({a: row.get(a) for a in attributes}, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def upsert_latest(existing: list[dict], incoming: list[dict], key: str) -> list[dict]:
    """Idempotent MERGE-by-key: incoming wins, re-running changes nothing.

    This mirrors Delta ``MERGE ... WHEN MATCHED THEN UPDATE / WHEN NOT
    MATCHED THEN INSERT`` for Silver fact-style tables (claims, payments).
    """
    merged = {row[key]: dict(row) for row in existing}
    for row in incoming:
        merged[row[key]] = dict(row)
    return list(merged.values())


def scd2_merge(
    dimension: list[dict],
    incoming: list[dict],
    effective_date: str,
    key: str = "policy_id",
) -> list[dict]:
    """Apply a batch of current-state rows to an SCD2 dimension.

    Each dimension row carries ``valid_from``, ``valid_to`` (None = still
    current) and ``is_current``. For each incoming row:
      * unknown key            -> insert as current version
      * known, hash unchanged  -> no-op (idempotent re-runs are safe)
      * known, hash changed    -> close current row at ``effective_date``
                                  and insert the new version from that date
    ``valid_to`` is exclusive, so point-in-time joins use
    ``event_date >= valid_from AND (valid_to IS NULL OR event_date < valid_to)``.
    """
    result = [dict(r) for r in dimension]
    current = {r[key]: r for r in result if r.get("is_current")}

    for row in incoming:
        k = row[key]
        new_hash = row_hash(row)
        existing = current.get(k)
        if existing is not None and existing.get("_row_hash") == new_hash:
            continue  # unchanged: nothing to do
        if existing is not None:
            existing["valid_to"] = effective_date
            existing["is_current"] = False
        new_version = {
            **row,
            "valid_from": effective_date,
            "valid_to": None,
            "is_current": True,
            "_row_hash": new_hash,
        }
        result.append(new_version)
        current[k] = new_version
    return result
