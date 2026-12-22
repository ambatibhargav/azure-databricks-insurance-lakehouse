"""Bronze -> Silver cleansing and Silver -> Gold shaping (pure Python).

Bronze = raw, as-landed, plus ingestion metadata.
Silver = typed, trimmed, de-duplicated, DQ-passed, one row per business key.
Gold   = business-ready aggregates / dimensions (see kpis.py and sql/).

The Spark wrappers in ``spark/`` implement the same steps with DataFrame
expressions; keeping the rules here means they are testable without Spark
and readable without a cluster.
"""

from __future__ import annotations

from datetime import date

from . import quality


def _clean_str(value: object) -> str:
    return str(value).strip().lower() if value is not None else ""


def _money(value: object) -> float:
    return round(float(value), 2)  # type: ignore[arg-type]


def cleanse_policy(row: dict) -> dict:
    inception = date.fromisoformat(str(row["inception_date"])[:10])
    expiry = date.fromisoformat(str(row["expiry_date"])[:10])
    return {
        "policy_id": str(row["policy_id"]).strip(),
        "customer_id": str(row["customer_id"]).strip(),
        "product": _clean_str(row["product"]),
        "region": _clean_str(row.get("region")),
        "inception_date": inception.isoformat(),
        "expiry_date": expiry.isoformat(),
        "inception_month": inception.strftime("%Y-%m"),
        "policy_term_days": (expiry - inception).days,
        "premium_gbp": _money(row["premium_gbp"]),
        "status": _clean_str(row["status"]),
        "updated_at": str(row.get("updated_at", "")),
    }


def cleanse_claim(row: dict) -> dict:
    claim_date = date.fromisoformat(str(row["claim_date"])[:10])
    return {
        "claim_id": str(row["claim_id"]).strip(),
        "policy_id": str(row["policy_id"]).strip(),
        "claim_date": claim_date.isoformat(),
        "claim_month": claim_date.strftime("%Y-%m"),
        "peril": _clean_str(row.get("peril")),
        "claim_amount_gbp": _money(row["claim_amount_gbp"]),
        "status": _clean_str(row["status"]),
        # Rejected claims are not a cost to the insurer; keep the flag explicit
        # so Gold KPIs never have to re-derive it.
        "is_incurred": _clean_str(row["status"]) != "rejected",
        "updated_at": str(row.get("updated_at", "")),
    }


def cleanse_payment(row: dict) -> dict:
    pay_date = date.fromisoformat(str(row["payment_date"])[:10])
    return {
        "payment_id": str(row["payment_id"]).strip(),
        "policy_id": str(row["policy_id"]).strip(),
        "payment_date": pay_date.isoformat(),
        "payment_month": pay_date.strftime("%Y-%m"),
        "amount_gbp": _money(row["amount_gbp"]),
        "method": _clean_str(row["method"]),
        "status": _clean_str(row["status"]),
        "is_collected": _clean_str(row["status"]) == "collected",
    }


def bronze_to_silver(bronze: dict[str, list[dict]]) -> dict[str, list[dict]]:
    """Full Bronze->Silver step for all three entities.

    Order matters: policies first, because claims/payments are checked
    referentially against the *valid* policy keys. Returns silver tables
    plus one quarantine list per entity.
    """
    policies = quality.dedupe_latest(bronze.get("policies", []), "policy_id")
    valid_policies, bad_policies = quality.split_valid_quarantine(
        policies, quality.policy_violations
    )
    silver_policies = [cleanse_policy(r) for r in valid_policies]
    known_ids = {r["policy_id"] for r in silver_policies}

    claims = quality.dedupe_latest(bronze.get("claims", []), "claim_id")
    valid_claims, bad_claims = quality.split_valid_quarantine(
        claims, lambda r: quality.claim_violations(r, known_ids)
    )

    payments = quality.dedupe_latest(bronze.get("payments", []), "payment_id")
    valid_payments, bad_payments = quality.split_valid_quarantine(
        payments, lambda r: quality.payment_violations(r, known_ids)
    )

    return {
        "policies": silver_policies,
        "claims": [cleanse_claim(r) for r in valid_claims],
        "payments": [cleanse_payment(r) for r in valid_payments],
        "quarantine_policies": bad_policies,
        "quarantine_claims": bad_claims,
        "quarantine_payments": bad_payments,
    }
