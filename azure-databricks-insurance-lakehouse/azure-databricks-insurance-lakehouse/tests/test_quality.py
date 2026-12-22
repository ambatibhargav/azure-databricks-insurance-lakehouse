import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from insurance_lakehouse import quality  # noqa: E402

VALID_POLICY = {
    "policy_id": "POL-1",
    "customer_id": "CUST-1",
    "product": "motor",
    "region": "london",
    "inception_date": "2025-01-01",
    "expiry_date": "2026-01-01",
    "premium_gbp": 600.0,
    "status": "active",
    "updated_at": "2025-01-01T09:00:00",
}


class TestPolicyRules(unittest.TestCase):
    def test_valid_policy_passes(self):
        self.assertEqual(quality.policy_violations(VALID_POLICY), [])

    def test_each_bad_field_is_named(self):
        bad = {**VALID_POLICY, "product": "spaceship", "premium_gbp": -5, "status": "???"}
        self.assertEqual(
            set(quality.policy_violations(bad)),
            {"product_not_recognised", "premium_not_positive", "status_not_recognised"},
        )

    def test_expiry_must_follow_inception(self):
        bad = {**VALID_POLICY, "expiry_date": "2024-12-31"}
        self.assertIn("expiry_not_after_inception", quality.policy_violations(bad))

    def test_unparseable_dates_quarantined_not_crashed(self):
        bad = {**VALID_POLICY, "inception_date": "not-a-date"}
        self.assertIn("policy_dates_unparseable", quality.policy_violations(bad))

    def test_case_and_whitespace_tolerated(self):
        messy = {**VALID_POLICY, "product": " Motor ", "status": "ACTIVE"}
        self.assertEqual(quality.policy_violations(messy), [])


class TestClaimPaymentRules(unittest.TestCase):
    def test_claim_against_unknown_policy(self):
        claim = {
            "claim_id": "CLM-1", "policy_id": "POL-404", "claim_date": "2025-06-01",
            "peril": "accident", "claim_amount_gbp": 100.0, "status": "open",
        }
        self.assertIn(
            "policy_id_not_found", quality.claim_violations(claim, {"POL-1"})
        )

    def test_payment_rules(self):
        payment = {
            "payment_id": "PAY-1", "policy_id": "POL-1", "payment_date": "2025-01-01",
            "amount_gbp": 0, "method": "cash", "status": "collected",
        }
        self.assertEqual(
            set(quality.payment_violations(payment, {"POL-1"})),
            {"amount_not_positive", "method_not_recognised"},
        )


class TestSplitAndDedupe(unittest.TestCase):
    def test_quarantine_rows_carry_reasons(self):
        rows = [VALID_POLICY, {**VALID_POLICY, "policy_id": "POL-2", "premium_gbp": 0}]
        valid, quarantined = quality.split_valid_quarantine(rows, quality.policy_violations)
        self.assertEqual(len(valid), 1)
        self.assertEqual(quarantined[0]["_dq_violations"], ["premium_not_positive"])
        self.assertEqual(quality.dq_summary(quarantined), {"premium_not_positive": 1})

    def test_dedupe_keeps_latest_version(self):
        rows = [
            {**VALID_POLICY, "status": "active", "updated_at": "2025-01-01T09:00:00"},
            {**VALID_POLICY, "status": "lapsed", "updated_at": "2025-06-01T09:00:00"},
            {**VALID_POLICY, "status": "active", "updated_at": "2025-03-01T09:00:00"},
        ]
        deduped = quality.dedupe_latest(rows, "policy_id")
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0]["status"], "lapsed")


if __name__ == "__main__":
    unittest.main()
