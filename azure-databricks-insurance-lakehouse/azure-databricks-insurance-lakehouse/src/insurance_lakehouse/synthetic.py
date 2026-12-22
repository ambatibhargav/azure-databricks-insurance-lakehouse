"""Deterministic synthetic insurance data generator.

Everything here is invented: IDs like ``POL-000001``, no real people, no
employer data. A fixed seed makes the output reproducible, which is what
lets the tests assert exact counts and lets a reviewer re-run the demo and
get the same numbers.

Entities:
  * policies  — one row per policy (motor / home / travel / pet)
  * claims    — zero or more claims per policy, dated inside the policy term
  * payments  — premium payments (monthly instalments or one annual payment)
"""

from __future__ import annotations

import random
from datetime import date, timedelta

PRODUCTS = ("motor", "home", "travel", "pet")
REGIONS = ("london", "south_east", "midlands", "north", "scotland", "wales", "south_west")
PERILS = {
    "motor": ("accident", "theft", "windscreen", "fire"),
    "home": ("escape_of_water", "theft", "storm", "fire", "accidental_damage"),
    "travel": ("medical", "cancellation", "lost_baggage", "delay"),
    "pet": ("vet_fees", "third_party_liability", "lost_pet"),
}
# Rough, invented premium ranges per product (GBP), and claim amounts as
# (low, high, mode) for a triangular distribution — most claims are small,
# a few are large, which keeps demo loss ratios in a believable 0.4-0.9 band.
PREMIUM_RANGE = {"motor": (350, 1400), "home": (180, 900), "travel": (40, 320), "pet": (120, 650)}
CLAIM_RANGE = {
    "motor": (100, 6000, 500),
    "home": (100, 4000, 350),
    "travel": (50, 1500, 150),
    "pet": (50, 2000, 250),
}


def generate(
    n_policies: int = 500,
    seed: int = 42,
    start: date = date(2025, 1, 1),
) -> dict[str, list[dict]]:
    """Return {'policies': [...], 'claims': [...], 'payments': [...]} as dict rows."""
    rng = random.Random(seed)
    policies: list[dict] = []
    claims: list[dict] = []
    payments: list[dict] = []
    claim_seq = payment_seq = 0

    for i in range(1, n_policies + 1):
        product = rng.choice(PRODUCTS)
        inception = start + timedelta(days=rng.randrange(0, 365))
        expiry = inception + timedelta(days=365)
        lo, hi = PREMIUM_RANGE[product]
        premium = round(rng.uniform(lo, hi), 2)
        status = rng.choices(
            ["active", "lapsed", "cancelled"], weights=[0.82, 0.12, 0.06]
        )[0]
        policy = {
            "policy_id": f"POL-{i:06d}",
            "customer_id": f"CUST-{rng.randrange(1, max(2, n_policies // 2)):06d}",
            "product": product,
            "region": rng.choice(REGIONS),
            "inception_date": inception.isoformat(),
            "expiry_date": expiry.isoformat(),
            "premium_gbp": premium,
            "status": status,
            "updated_at": inception.isoformat() + "T09:00:00",
        }
        policies.append(policy)

        # ~22% of policies claim at least once; a few claim twice.
        for _ in range(rng.choices([0, 1, 2], weights=[0.78, 0.20, 0.02])[0]):
            claim_seq += 1
            claim_date = inception + timedelta(days=rng.randrange(1, 364))
            clo, chi, cmode = CLAIM_RANGE[product]
            claims.append(
                {
                    "claim_id": f"CLM-{claim_seq:06d}",
                    "policy_id": policy["policy_id"],
                    "claim_date": claim_date.isoformat(),
                    "peril": rng.choice(PERILS[product]),
                    "claim_amount_gbp": round(rng.triangular(clo, chi, cmode), 2),
                    "status": rng.choices(
                        ["open", "settled", "rejected"], weights=[0.25, 0.65, 0.10]
                    )[0],
                    "updated_at": claim_date.isoformat() + "T12:00:00",
                }
            )

        # Premium payment: annual in full, or 12 monthly instalments.
        if rng.random() < 0.4:
            payment_seq += 1
            payments.append(_payment(payment_seq, policy, inception, premium, rng))
        else:
            instalment = round(premium / 12, 2)
            for month in range(12):
                payment_seq += 1
                pay_date = inception + timedelta(days=30 * month)
                payments.append(_payment(payment_seq, policy, pay_date, instalment, rng))

    return {"policies": policies, "claims": claims, "payments": payments}


def _payment(seq: int, policy: dict, pay_date: date, amount: float, rng: random.Random) -> dict:
    return {
        "payment_id": f"PAY-{seq:06d}",
        "policy_id": policy["policy_id"],
        "payment_date": pay_date.isoformat(),
        "amount_gbp": amount,
        "method": rng.choice(["direct_debit", "card", "bank_transfer"]),
        "status": rng.choices(["collected", "failed", "refunded"], weights=[0.93, 0.05, 0.02])[0],
    }
