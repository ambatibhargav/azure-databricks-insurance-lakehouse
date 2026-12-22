"""Gold-layer KPI aggregates (pure Python twin of sql/gold_marts.sql).

Headline insurance KPIs:
  * Gross written premium (GWP) — premium of policies incepted in the period
  * Incurred claims             — open + settled claim amounts (not rejected)
  * Loss ratio                  — incurred claims / GWP (the classic headline)
  * Claim frequency             — claims per policy
  * Collection rate             — collected payments / attempted payments
"""

from __future__ import annotations

from collections import defaultdict


def _ratio(numerator: float, denominator: float) -> float | None:
    """None instead of ZeroDivisionError / inf when there is no premium base."""
    return round(numerator / denominator, 4) if denominator else None


def product_month_kpis(
    policies: list[dict], claims: list[dict], payments: list[dict]
) -> list[dict]:
    """One Gold row per (inception_month, product), sorted for stable output."""
    policy_product = {p["policy_id"]: p["product"] for p in policies}
    policy_month = {p["policy_id"]: p["inception_month"] for p in policies}

    buckets: dict[tuple[str, str], dict] = {}

    def bucket(month: str, product: str) -> dict:
        return buckets.setdefault(
            (month, product),
            {
                "month": month,
                "product": product,
                "policy_count": 0,
                "gross_written_premium_gbp": 0.0,
                "claim_count": 0,
                "incurred_claims_gbp": 0.0,
                "collected_payments_gbp": 0.0,
                "attempted_payments_gbp": 0.0,
            },
        )

    for p in policies:
        b = bucket(p["inception_month"], p["product"])
        b["policy_count"] += 1
        b["gross_written_premium_gbp"] += p["premium_gbp"]

    for c in claims:
        # Attribute the claim to its policy's inception cohort so the loss
        # ratio compares like with like (cohort view). sql/kpi_queries.sql
        # also shows the accident-month view.
        month, product = policy_month.get(c["policy_id"]), policy_product.get(c["policy_id"])
        if month is None or not c.get("is_incurred", True):
            continue
        b = bucket(month, product)
        b["claim_count"] += 1
        b["incurred_claims_gbp"] += c["claim_amount_gbp"]

    for pay in payments:
        month, product = policy_month.get(pay["policy_id"]), policy_product.get(pay["policy_id"])
        if month is None:
            continue
        b = bucket(month, product)
        b["attempted_payments_gbp"] += pay["amount_gbp"]
        if pay.get("is_collected"):
            b["collected_payments_gbp"] += pay["amount_gbp"]

    rows = []
    for b in buckets.values():
        gwp = round(b["gross_written_premium_gbp"], 2)
        incurred = round(b["incurred_claims_gbp"], 2)
        rows.append(
            {
                **b,
                "gross_written_premium_gbp": gwp,
                "incurred_claims_gbp": incurred,
                "collected_payments_gbp": round(b["collected_payments_gbp"], 2),
                "attempted_payments_gbp": round(b["attempted_payments_gbp"], 2),
                "loss_ratio": _ratio(incurred, gwp),
                "claim_frequency": _ratio(b["claim_count"], b["policy_count"]),
                "avg_claim_gbp": (
                    round(incurred / b["claim_count"], 2) if b["claim_count"] else None
                ),
                "collection_rate": _ratio(
                    b["collected_payments_gbp"], b["attempted_payments_gbp"]
                ),
            }
        )
    return sorted(rows, key=lambda r: (r["month"], r["product"]))


def region_summary(policies: list[dict], claims: list[dict]) -> list[dict]:
    """Policy / premium / incurred-claims totals by region."""
    policy_region = {p["policy_id"]: p["region"] for p in policies}
    agg: dict[str, dict] = defaultdict(
        lambda: {"region": "", "policy_count": 0, "gwp_gbp": 0.0, "incurred_gbp": 0.0}
    )
    for p in policies:
        a = agg[p["region"]]
        a["region"] = p["region"]
        a["policy_count"] += 1
        a["gwp_gbp"] += p["premium_gbp"]
    for c in claims:
        region = policy_region.get(c["policy_id"])
        if region and c.get("is_incurred", True):
            agg[region]["incurred_gbp"] += c["claim_amount_gbp"]
    rows = [
        {
            **a,
            "gwp_gbp": round(a["gwp_gbp"], 2),
            "incurred_gbp": round(a["incurred_gbp"], 2),
            "loss_ratio": _ratio(a["incurred_gbp"], a["gwp_gbp"]),
        }
        for a in agg.values()
    ]
    return sorted(rows, key=lambda r: r["region"])
