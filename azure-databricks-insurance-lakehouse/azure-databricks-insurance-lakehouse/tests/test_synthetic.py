"""Synthetic generator: deterministic, referentially consistent, sane ranges.

Tests use unittest.TestCase so they run under both pytest (CI) and plain
``python -m unittest`` on a machine with nothing installed.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from insurance_lakehouse import synthetic  # noqa: E402


class TestSynthetic(unittest.TestCase):
    def test_deterministic_for_same_seed(self):
        a = synthetic.generate(n_policies=50, seed=7)
        b = synthetic.generate(n_policies=50, seed=7)
        self.assertEqual(a, b)

    def test_different_seed_differs(self):
        a = synthetic.generate(n_policies=50, seed=7)
        b = synthetic.generate(n_policies=50, seed=8)
        self.assertNotEqual(a["policies"], b["policies"])

    def test_counts_and_unique_keys(self):
        data = synthetic.generate(n_policies=200, seed=42)
        self.assertEqual(len(data["policies"]), 200)
        for entity, key in (
            ("policies", "policy_id"),
            ("claims", "claim_id"),
            ("payments", "payment_id"),
        ):
            ids = [r[key] for r in data[entity]]
            self.assertEqual(len(ids), len(set(ids)), f"duplicate {key}")

    def test_referential_integrity(self):
        data = synthetic.generate(n_policies=200, seed=42)
        policy_ids = {p["policy_id"] for p in data["policies"]}
        self.assertTrue(all(c["policy_id"] in policy_ids for c in data["claims"]))
        self.assertTrue(all(p["policy_id"] in policy_ids for p in data["payments"]))

    def test_claims_inside_policy_term_and_positive_amounts(self):
        data = synthetic.generate(n_policies=200, seed=42)
        policies = {p["policy_id"]: p for p in data["policies"]}
        for claim in data["claims"]:
            policy = policies[claim["policy_id"]]
            self.assertGreaterEqual(claim["claim_date"], policy["inception_date"])
            self.assertLessEqual(claim["claim_date"], policy["expiry_date"])
            self.assertGreater(claim["claim_amount_gbp"], 0)
        self.assertTrue(all(p["premium_gbp"] > 0 for p in data["policies"]))


if __name__ == "__main__":
    unittest.main()
