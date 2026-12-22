"""Data-quality rules with quarantine.

Pattern used throughout the lakehouse: a row either passes every rule and
flows to Silver, or it is written to a quarantine table *with the list of
failed rules attached* — never silently dropped. That gives data stewards
something to triage and gives the pipeline an auditable reject rate.

These are pure-Python functions over dict rows so the exact rules that run
in Spark (see ``spark/silver.py``) are unit-testable without a cluster.
"""

from __future__ import annotations

from datetime import date

POLICY_PRODUCTS = {"motor", "home", "travel", "pet"}
POLICY_STATUSES = {"active", "lapsed", "cancelled"}
CLAIM_STATUSES = {"open", "settled", "rejected"}
PAYMENT_METHODS = {"direct_debit", "card", "bank_transfer"}
PAYMENT_STATUSES = {"collected", "failed", "refunded"}


def _parse_date(value: object) -> date | None:
    try:
        return date.fromisoformat(str(value)[:10])
    except (ValueError, TypeError):
        return None


def _is_positive_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0


def policy_violations(row: dict) -> list[str]:
    """Rule names this policy row breaks (empty list = valid)."""
    problems: list[str] = []
    if not row.get("policy_id"):
        problems.append("policy_id_missing")
    if not row.get("customer_id"):
        problems.append("customer_id_missing")
    if str(row.get("product", "")).strip().lower() not in POLICY_PRODUCTS:
        problems.append("product_not_recognised")
    if str(row.get("status", "")).strip().lower() not in POLICY_STATUSES:
        problems.append("status_not_recognised")
    if not _is_positive_number(row.get("premium_gbp")):
        problems.append("premium_not_positive")
    inception, expiry = _parse_date(row.get("inception_date")), _parse_date(row.get("expiry_date"))
    if inception is None or expiry is None:
        problems.append("policy_dates_unparseable")
    elif expiry <= inception:
        problems.append("expiry_not_after_inception")
    return problems


def claim_violations(row: dict, known_policy_ids: set[str] | None = None) -> list[str]:
    problems: list[str] = []
    if not row.get("claim_id"):
        problems.append("claim_id_missing")
    if not row.get("policy_id"):
        problems.append("policy_id_missing")
    elif known_policy_ids is not None and row["policy_id"] not in known_policy_ids:
        # Referential integrity: a claim against a policy we have never seen.
        problems.append("policy_id_not_found")
    if not _is_positive_number(row.get("claim_amount_gbp")):
        problems.append("claim_amount_not_positive")
    if _parse_date(row.get("claim_date")) is None:
        problems.append("claim_date_unparseable")
    if str(row.get("status", "")).strip().lower() not in CLAIM_STATUSES:
        problems.append("status_not_recognised")
    return problems


def payment_violations(row: dict, known_policy_ids: set[str] | None = None) -> list[str]:
    problems: list[str] = []
    if not row.get("payment_id"):
        problems.append("payment_id_missing")
    if not row.get("policy_id"):
        problems.append("policy_id_missing")
    elif known_policy_ids is not None and row["policy_id"] not in known_policy_ids:
        problems.append("policy_id_not_found")
    if not _is_positive_number(row.get("amount_gbp")):
        problems.append("amount_not_positive")
    if _parse_date(row.get("payment_date")) is None:
        problems.append("payment_date_unparseable")
    if str(row.get("method", "")).strip().lower() not in PAYMENT_METHODS:
        problems.append("method_not_recognised")
    if str(row.get("status", "")).strip().lower() not in PAYMENT_STATUSES:
        problems.append("status_not_recognised")
    return problems


def split_valid_quarantine(
    rows: list[dict], violation_fn
) -> tuple[list[dict], list[dict]]:
    """Split rows into (valid, quarantined).

    Quarantined rows are copies with a ``_dq_violations`` field listing the
    failed rules — exactly what lands in the quarantine Delta table.
    """
    valid, quarantined = [], []
    for row in rows:
        problems = violation_fn(row)
        if problems:
            quarantined.append({**row, "_dq_violations": problems})
        else:
            valid.append(row)
    return valid, quarantined


def dedupe_latest(rows: list[dict], key: str, order_by: str = "updated_at") -> list[dict]:
    """Keep one row per key: the one with the greatest ``order_by`` value.

    Bronze can contain re-delivered / late-arriving versions of a record;
    Silver keeps the latest. Ties keep the last row seen. This is the
    pure-Python twin of the Spark ``row_number()`` window in silver.py.
    """
    best: dict[object, dict] = {}
    for row in rows:
        k = row.get(key)
        if k not in best or str(row.get(order_by, "")) >= str(best[k].get(order_by, "")):
            best[k] = row
    return list(best.values())


def dq_summary(quarantined: list[dict]) -> dict[str, int]:
    """Count quarantined rows per violated rule — the steward's triage view."""
    counts: dict[str, int] = {}
    for row in quarantined:
        for rule in row.get("_dq_violations", []):
            counts[rule] = counts.get(rule, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: -kv[1]))
