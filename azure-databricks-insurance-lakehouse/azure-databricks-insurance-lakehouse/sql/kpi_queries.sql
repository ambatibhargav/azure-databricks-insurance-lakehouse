-- ============================================================================
-- Analyst KPI queries against the Gold layer (examples for dashboards/BI).
-- ============================================================================

-- 1) Loss ratio trend by product (cohort view, from the KPI mart).
SELECT month, product, policy_count, gross_written_premium_gbp,
       incurred_claims_gbp, loss_ratio, claim_frequency, collection_rate
FROM insurance_dev.gold.product_month_kpis
ORDER BY month, product;

-- 2) Accident-month view: claims by the month they happened, not cohort.
--    Finance teams usually want both views; they answer different questions.
SELECT
    c.claim_month,
    p.product,
    COUNT(*)                        AS claim_count,
    ROUND(SUM(c.claim_amount_gbp), 2) AS incurred_claims_gbp,
    ROUND(AVG(c.claim_amount_gbp), 2) AS avg_claim_gbp
FROM insurance_dev.silver.claims c
JOIN insurance_dev.silver.policies p ON p.policy_id = c.policy_id
WHERE c.is_incurred
GROUP BY c.claim_month, p.product
ORDER BY c.claim_month, p.product;

-- 3) Top perils by incurred cost.
SELECT peril,
       COUNT(*)                          AS claim_count,
       ROUND(SUM(claim_amount_gbp), 2)   AS incurred_claims_gbp,
       ROUND(AVG(claim_amount_gbp), 2)   AS avg_claim_gbp
FROM insurance_dev.silver.claims
WHERE is_incurred
GROUP BY peril
ORDER BY incurred_claims_gbp DESC
LIMIT 10;

-- 4) Point-in-time join: what was the policy's status/premium on the day
--    each claim occurred? (This is why dim_policy is SCD2.)
SELECT
    c.claim_id,
    c.claim_date,
    d.policy_id,
    d.product,
    d.status      AS status_at_claim,
    d.premium_gbp AS premium_at_claim,
    c.claim_amount_gbp
FROM insurance_dev.silver.claims c
JOIN insurance_dev.gold.dim_policy d
  ON d.policy_id = c.policy_id
 AND c.claim_date >= d.valid_from
 AND (d.valid_to IS NULL OR c.claim_date < d.valid_to);  -- valid_to exclusive

-- 5) Failed-payment watchlist: policies with repeated collection failures.
SELECT policy_id,
       COUNT(*) AS failed_payments,
       ROUND(SUM(amount_gbp), 2) AS failed_amount_gbp
FROM insurance_dev.silver.payments
WHERE status = 'failed'
GROUP BY policy_id
HAVING COUNT(*) >= 2
ORDER BY failed_amount_gbp DESC;
