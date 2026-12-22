import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from insurance_lakehouse import scd2  # noqa: E402
from insurance_lakehouse.config import LakehouseConfig  # noqa: E402
from insurance_lakehouse.spark.merge import scd2_merge_sql  # noqa: E402

POLICY = {
    "policy_id": "POL-1", "customer_id": "CUST-1", "product": "motor",
    "region": "london", "premium_gbp": 600.0, "status": "active",
}


class TestScd2(unittest.TestCase):
    def test_first_load_inserts_current_version(self):
        dim = scd2.scd2_merge([], [POLICY], effective_date="2025-01-01")
        self.assertEqual(len(dim), 1)
        self.assertTrue(dim[0]["is_current"])
        self.assertIsNone(dim[0]["valid_to"])

    def test_unchanged_rerun_is_idempotent(self):
        dim = scd2.scd2_merge([], [POLICY], effective_date="2025-01-01")
        dim2 = scd2.scd2_merge(dim, [POLICY], effective_date="2025-02-01")
        self.assertEqual(len(dim2), 1)

    def test_change_closes_old_and_opens_new_version(self):
        dim = scd2.scd2_merge([], [POLICY], effective_date="2025-01-01")
        changed = {**POLICY, "status": "lapsed"}
        dim = scd2.scd2_merge(dim, [changed], effective_date="2025-07-01")
        self.assertEqual(len(dim), 2)
        old = [r for r in dim if not r["is_current"]][0]
        new = [r for r in dim if r["is_current"]][0]
        self.assertEqual(old["valid_to"], "2025-07-01")  # exclusive end
        self.assertEqual(new["valid_from"], "2025-07-01")
        self.assertEqual(new["status"], "lapsed")

    def test_untracked_attribute_change_is_noop(self):
        dim = scd2.scd2_merge([], [POLICY], effective_date="2025-01-01")
        dim2 = scd2.scd2_merge(
            dim, [{**POLICY, "customer_id": "CUST-9"}], effective_date="2025-02-01"
        )
        self.assertEqual(len(dim2), 1)

    def test_upsert_latest_is_idempotent(self):
        rows = [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]
        once = scd2.upsert_latest([], rows, key="id")
        twice = scd2.upsert_latest(once, rows, key="id")
        self.assertEqual(sorted(once, key=lambda r: r["id"]), sorted(twice, key=lambda r: r["id"]))
        updated = scd2.upsert_latest(once, [{"id": 1, "v": "z"}], key="id")
        self.assertEqual({r["id"]: r["v"] for r in updated}, {1: "z", 2: "b"})

    def test_scd2_sql_shape(self):
        sql = scd2_merge_sql("gold.dim_policy", "src", "2025-07-01")
        self.assertIn("MERGE INTO gold.dim_policy", sql)
        self.assertIn("is_current = false", sql)
        self.assertIn("2025-07-01", sql)


class TestConfig(unittest.TestCase):
    def test_table_names(self):
        config = LakehouseConfig(catalog="insurance_prod")
        self.assertEqual(config.table("silver", "policies"), "insurance_prod.silver.policies")
        self.assertEqual(
            config.table("quarantine", "claims"), "insurance_prod.quarantine.claims"
        )

    def test_env_overrides(self):
        config = LakehouseConfig.from_env(
            {"LAKEHOUSE_CATALOG": "cat_x", "LAKEHOUSE_ENV": "prod"}
        )
        self.assertEqual(config.catalog, "cat_x")
        self.assertEqual(config.environment, "prod")
        self.assertEqual(config.bronze_schema, "bronze")  # default kept


if __name__ == "__main__":
    unittest.main()
