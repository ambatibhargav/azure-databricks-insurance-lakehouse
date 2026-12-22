-- ============================================================================
-- Data-quality monitoring queries (run after each load; alert on breaches).
-- In production these feed a DQ dashboard / Lakeflow expectations report.
-- ============================================================================

-- 1) Quarantine volume by entity and rule — the steward's triage queue.
SELECT 'policies' AS entity, rule, COUNT(*) AS quarantined_rows
FROM insurance_dev.quarantine.policies
LATERAL VIEW explode(_dq_violations) t AS rule
GROUP BY rule
UNION ALL
SELECT 'claims', rule, COUNT(*)
FROM insurance_dev.quarantine.claims
LATERAL VIEW explode(_dq_violations) t AS rule
GROUP BY rule
UNION ALL
SELECT 'payments', rule, COUNT(*)
FROM insurance_dev.quarantine.payments
LATERAL VIEW explode(_dq_violations) t AS rule
GROUP BY rule
ORDER BY entity, quarantined_rows DESC;

-- 2) Reconciliation: Bronze distinct keys = Silver rows + quarantined rows.
--    A mismatch means rows were lost or double-counted between layers.
SELECT
    (SELECT COUNT(DISTINCT policy_id) FROM insurance_dev.bronze.policies)  AS bronze_keys,
    (SELECT COUNT(*) FROM insurance_dev.silver.policies)                   AS silver_rows,
    (SELECT COUNT(*) FROM insurance_dev.quarantine.policies)               AS quarantine_rows;

-- 3) Uniqueness guard on Silver business keys (should return zero rows).
SELECT policy_id, COUNT(*) AS n
FROM insurance_dev.silver.policies
GROUP BY policy_id
HAVING COUNT(*) > 1;

-- 4) Referential guard (should return zero rows; orphans go to quarantine).
SELECT c.claim_id, c.policy_id
FROM insurance_dev.silver.claims c
LEFT JOIN insurance_dev.silver.policies p ON p.policy_id = c.policy_id
WHERE p.policy_id IS NULL;

-- 5) SCD2 integrity: exactly one current version per policy.
SELECT policy_id, COUNT(*) AS current_versions
FROM insurance_dev.gold.dim_policy
WHERE is_current = true
GROUP BY policy_id
HAVING COUNT(*) <> 1;
