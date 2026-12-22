-- ============================================================================
-- Gold marts (Databricks SQL / Unity Catalog)
-- Catalog/schema names are parameters in the job; insurance_dev shown here.
-- These statements are the SQL twin of src/insurance_lakehouse/kpis.py and
-- spark/gold.py — same definitions, so Spark and SQL consumers agree.
-- ============================================================================

-- Headline KPI mart: one row per inception month x product (cohort view).
CREATE OR REPLACE TABLE insurance_dev.gold.product_month_kpis AS
WITH policy_base AS (
    SELECT
        inception_month,
        product,
        COUNT(*)            AS policy_count,
        SUM(premium_gbp)    AS gross_written_premium_gbp
    FROM insurance_dev.silver.policies
    GROUP BY inception_month, product
),
claim_agg AS (
    -- Attribute claims to the policy's inception cohort; rejected claims
    -- are not incurred cost (is_incurred is set once, in Silver).
    SELECT
        p.inception_month,
        p.product,
        COUNT(*)                  AS claim_count,
        SUM(c.claim_amount_gbp)   AS incurred_claims_gbp
    FROM insurance_dev.silver.claims c
    JOIN insurance_dev.silver.policies p ON p.policy_id = c.policy_id
    WHERE c.is_incurred
    GROUP BY p.inception_month, p.product
),
payment_agg AS (
    SELECT
        p.inception_month,
        p.product,
        SUM(pay.amount_gbp) AS attempted_payments_gbp,
        SUM(CASE WHEN pay.is_collected THEN pay.amount_gbp ELSE 0 END)
                            AS collected_payments_gbp
    FROM insurance_dev.silver.payments pay
    JOIN insurance_dev.silver.policies p ON p.policy_id = pay.policy_id
    GROUP BY p.inception_month, p.product
)
SELECT
    pb.inception_month AS month,
    pb.product,
    pb.policy_count,
    ROUND(pb.gross_written_premium_gbp, 2)              AS gross_written_premium_gbp,
    COALESCE(ca.claim_count, 0)                         AS claim_count,
    ROUND(COALESCE(ca.incurred_claims_gbp, 0), 2)      AS incurred_claims_gbp,
    -- Loss ratio: guard the denominator instead of emitting inf/NULL noise.
    CASE WHEN pb.gross_written_premium_gbp > 0
         THEN ROUND(COALESCE(ca.incurred_claims_gbp, 0)
                    / pb.gross_written_premium_gbp, 4)
    END                                                 AS loss_ratio,
    ROUND(COALESCE(ca.claim_count, 0) / pb.policy_count, 4)
                                                        AS claim_frequency,
    CASE WHEN COALESCE(ca.claim_count, 0) > 0
         THEN ROUND(ca.incurred_claims_gbp / ca.claim_count, 2)
    END                                                 AS avg_claim_gbp,
    CASE WHEN pa.attempted_payments_gbp > 0
         THEN ROUND(pa.collected_payments_gbp / pa.attempted_payments_gbp, 4)
    END                                                 AS collection_rate
FROM policy_base pb
LEFT JOIN claim_agg   ca ON ca.inception_month = pb.inception_month
                        AND ca.product = pb.product
LEFT JOIN payment_agg pa ON pa.inception_month = pb.inception_month
                        AND pa.product = pb.product;

-- Region summary mart.
CREATE OR REPLACE TABLE insurance_dev.gold.region_summary AS
SELECT
    p.region,
    COUNT(DISTINCT p.policy_id)                 AS policy_count,
    ROUND(SUM(p.premium_gbp), 2)                AS gross_written_premium_gbp,
    ROUND(COALESCE(SUM(c.claim_amount_gbp), 0), 2) AS incurred_claims_gbp,
    CASE WHEN SUM(p.premium_gbp) > 0
         THEN ROUND(COALESCE(SUM(c.claim_amount_gbp), 0) / SUM(p.premium_gbp), 4)
    END                                         AS loss_ratio
FROM insurance_dev.silver.policies p
LEFT JOIN insurance_dev.silver.claims c
       ON c.policy_id = p.policy_id AND c.is_incurred
GROUP BY p.region;

-- Current-state policy dimension view (SCD2 history stays in dim_policy).
CREATE OR REPLACE VIEW insurance_dev.gold.dim_policy_current AS
SELECT *
FROM insurance_dev.gold.dim_policy
WHERE is_current = true;
