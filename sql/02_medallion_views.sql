-- DuckDB Analytical SQL Views over LakePulse Silver, Quarantine, and Gold Parquet Layers

CREATE OR REPLACE VIEW v_gold_daily_gmv AS
SELECT
    event_date,
    currency,
    CAST(SUM(total_orders) AS BIGINT) AS total_orders,
    CAST(SUM(paid_orders) AS BIGINT) AS paid_orders,
    CAST(SUM(refunded_orders) AS BIGINT) AS refunded_orders,
    CAST(SUM(pending_orders) AS BIGINT) AS pending_orders,
    CAST(SUM(units_sold) AS BIGINT) AS units_sold,
    ROUND(SUM(gross_gmv), 2) AS gross_gmv,
    ROUND(SUM(net_paid_revenue), 2) AS net_paid_revenue,
    ROUND(SUM(refunded_gmv), 2) AS refunded_gmv,
    CASE
        WHEN SUM(total_orders) = 0 THEN 0.0
        ELSE ROUND(CAST(SUM(refunded_orders) AS DOUBLE) / SUM(total_orders), 4)
    END AS order_refund_rate
FROM gold_daily_sku_revenue
GROUP BY event_date, currency
ORDER BY event_date ASC, currency ASC;

CREATE OR REPLACE VIEW v_sku_leaderboard AS
SELECT
    sku,
    currency,
    CAST(SUM(total_orders) AS BIGINT) AS total_orders,
    CAST(SUM(paid_orders) AS BIGINT) AS paid_orders,
    CAST(SUM(units_sold) AS BIGINT) AS units_sold,
    ROUND(SUM(net_paid_revenue), 2) AS net_paid_revenue,
    ROUND(SUM(refunded_gmv), 2) AS refunded_gmv,
    CASE
        WHEN SUM(paid_orders) = 0 THEN 0.0
        ELSE ROUND(SUM(net_paid_revenue) / SUM(paid_orders), 2)
    END AS avg_paid_order_value,
    CAST(
        DENSE_RANK() OVER (PARTITION BY currency ORDER BY SUM(net_paid_revenue) DESC, sku ASC)
        AS BIGINT
    ) AS revenue_rank
FROM gold_daily_sku_revenue
GROUP BY sku, currency
ORDER BY currency ASC, revenue_rank ASC, sku ASC;

CREATE OR REPLACE VIEW v_user_ledger_reconciliation AS
SELECT
    user_id,
    currency,
    order_count,
    paid_order_total,
    refunded_order_total,
    wallet_tx_count,
    wallet_purchase_total,
    wallet_refund_total,
    ledger_discrepancy,
    CASE
        WHEN ABS(ledger_discrepancy) < 0.01 THEN 'MATCHED'
        ELSE 'DISCREPANCY'
    END AS reconciliation_status
FROM gold_user_wallet_reconciliation
ORDER BY user_id ASC, currency ASC;

CREATE OR REPLACE VIEW v_quarantine_breakdown AS
WITH raw_reasons AS (
    SELECT
        'orders' AS table_name,
        UNNEST(STRING_SPLIT(violation_reasons, ',')) AS violation_rule
    FROM quarantine_orders
    WHERE violation_reasons IS NOT NULL AND violation_reasons <> ''
    UNION ALL
    SELECT
        'wallet_ledger' AS table_name,
        UNNEST(STRING_SPLIT(violation_reasons, ',')) AS violation_rule
    FROM quarantine_wallet_ledger
    WHERE violation_reasons IS NOT NULL AND violation_reasons <> ''
)
SELECT
    table_name,
    violation_rule,
    CAST(COUNT(*) AS BIGINT) AS rejected_occurrences
FROM raw_reasons
GROUP BY table_name, violation_rule
ORDER BY table_name ASC, rejected_occurrences DESC, violation_rule ASC;
