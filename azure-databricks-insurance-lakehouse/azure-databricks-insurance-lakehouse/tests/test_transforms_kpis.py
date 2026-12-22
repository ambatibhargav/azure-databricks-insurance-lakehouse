import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from insurance_lakehouse import kpis, synthetic, transforms  # noqa: E402


def bronze_fixture():
    return {
        "policies": [
            {
                "policy_id": "POL-1", "customer_id": "CUST-1", "product": " Motor ",
                "region": "London", "inception_date": "2025-01-15",
                "expiry_date": "2026-01-15", "premium_gbp": 1000.0,
                "status": "ACTIVE", "updated_at": "2025-01-15T09:00:00",
            },
            {  # invalid: negative premium -> quarantine
                "policy_id": "POL-2", "customer_id": "CUST-2", "product": "home",
                "region": "north", "inception_date": "2025-01-01",
                "expiry_date": "2026-01-01", "premium_gbp": -10.0,
                "status": "active", "updated_at": "2025-01-01T09:00:00",
            },
        ],
        "claims": [
            {
                "claim_id": "CLM-1", "policy_id": "POL-1", "claim_date": "2025-05-01",
                "peril": "Accident", "claim_amount_gbp": 400.0, "status": "settled",
                "updated_at": "2025-05-01T12:00:00",
            },
            {  # rejected: excluded from incurred
                "claim_id": "CLM-2", "policy_id": "POL-1", "claim_date": "2025-06-01",
                "peril": "theft", "claim_amount_gbp": 999.0, "status": "rejected",
                "updated_at": "2025-06-01T12:00:00",
            },
            {  # orphan: policy quarantined, so this fails referential check
                "claim_id": "CLM-3", "policy_id": "POL-2", "claim_date": "2025-06-01",
                "peril": "fire", "claim_amount_gbp": 100.0, "status": "open",
                "updated_at": "2025-06-01T12:00:00",
            },
        ],
        "payments": [
            {
                "payment_id": "PAY-1", "policy_id": "POL-1", "payment_date": "2025-01-15",
                "amount_gbp": 1000.0, "method": "card", "status": "collected",
            },
        ],
    }


class TestBronzeToSilver(unittest.TestCase):
    def test_cleansing_and_quarantine(self):
        silver = transforms.bronze_to_silver(bronze_fixture())
        self.assertEqual(len(silver["policies"]), 1)
        policy = silver["policies"][0]
        self.assertEqual(policy["product"], "motor")  # trimmed + lower-cased
        self.assertEqual(policy["inception_month"], "2025-01")
        self.assertEqual(policy["policy_term_days"], 365)
        self.assertEqual(len(silver["quarantine_policies"]), 1)
        self.assertEqual(len(silver["claims"]), 2)
        self.assertEqual(len(silver["quarantine_claims"]), 1)
        self.assertIn(
            "policy_id_not_found", silver["quarantine_claims"][0]["_dq_violations"]
        )

    def test_generated_data_flows_through_clean(self):
        # The generator only produces valid rows: nothing should quarantine.
        silver = transforms.bronze_to_silver(synthetic.generate(300, seed=42))
        self.assertEqual(len(silver["policies"]), 300)
        self.assertEqual(silver["quarantine_policies"], [])
        self.assertEqual(silver["quarantine_claims"], [])
        self.assertEqual(silver["quarantine_payments"], [])


class TestKpis(unittest.TestCase):
    def test_loss_ratio_and_collection_rate(self):
        silver = transforms.bronze_to_silver(bronze_fixture())
        rows = kpis.product_month_kpis(
            silver["policies"], silver["claims"], silver["payments"]
        )
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["gross_written_premium_gbp"], 1000.0)
        self.assertEqual(row["incurred_claims_gbp"], 400.0)  # rejected excluded
        self.assertEqual(row["loss_ratio"], 0.4)
        self.assertEqual(row["claim_count"], 1)
        self.assertEqual(row["collection_rate"], 1.0)

    def test_kpis_reconcile_to_silver_totals(self):
        silver = transforms.bronze_to_silver(synthetic.generate(500, seed=42))
        rows = kpis.product_month_kpis(
            silver["policies"], silver["claims"], silver["payments"]
        )
        self.assertEqual(sum(r["policy_count"] for r in rows), 500)
        gwp = round(sum(r["gross_written_premium_gbp"] for r in rows), 2)
        self.assertAlmostEqual(
            gwp, round(sum(p["premium_gbp"] for p in silver["policies"]), 2), places=2
        )

    def test_region_summary(self):
        silver = transforms.bronze_to_silver(synthetic.generate(200, seed=1))
        rows = kpis.region_summary(silver["policies"], silver["claims"])
        self.assertEqual(sum(r["policy_count"] for r in rows), 200)
        self.assertTrue(all(r["loss_ratio"] is None or r["loss_ratio"] >= 0 for r in rows))


if __name__ == "__main__":
    unittest.main()
