-- 1. Monthly Revenue with MoM Growth % & 3-Month Rolling Average
CREATE OR REPLACE VIEW vw_monthly_revenue AS
WITH monthly AS (
    SELECT
        d.year,
        d.month,
        DATE_TRUNC('month', d.full_date)::date AS revenue_month,
        ROUND(SUM(f.total_item_value)::numeric, 2) AS total_revenue,
        COUNT(DISTINCT f.order_id) AS total_orders,
        ROUND(AVG(f.delivery_days)::numeric, 1) AS avg_delivery_days
    FROM fact_sales f
    JOIN dim_date d ON f.date_key = d.date_key
    WHERE f.order_status = 'delivered'
    GROUP BY d.year, d.month, DATE_TRUNC('month', d.full_date)
)
SELECT
    revenue_month,
    total_revenue,
    total_orders,
    avg_delivery_days,
    ROUND(
        (total_revenue - LAG(total_revenue) OVER (ORDER BY revenue_month))
        / NULLIF(LAG(total_revenue) OVER (ORDER BY revenue_month), 0) * 100,
        2
    ) AS mom_growth_pct,
    ROUND(
        AVG(total_revenue) OVER (ORDER BY revenue_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
        2
    ) AS rolling_3m_avg_revenue
FROM monthly
ORDER BY revenue_month;

-- 2. Top Product Categories Ranked with Revenue Share %
CREATE OR REPLACE VIEW vw_category_performance AS
WITH cat_agg AS (
    SELECT
        p.product_category,
        ROUND(SUM(f.total_item_value)::numeric, 2) AS total_revenue,
        COUNT(DISTINCT f.order_id) AS total_orders,
        ROUND(AVG(f.price)::numeric, 2) AS avg_item_price
    FROM fact_sales f
    JOIN dim_products p ON f.product_id = p.product_id
    WHERE f.order_status = 'delivered'
    GROUP BY p.product_category
)
SELECT
    product_category,
    total_revenue,
    total_orders,
    avg_item_price,
    DENSE_RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank,
    ROUND(total_revenue / SUM(total_revenue) OVER () * 100, 2) AS revenue_share_pct
FROM cat_agg;

-- 3. State-Level Revenue & Payment Breakdown
CREATE OR REPLACE VIEW vw_state_payment_metrics AS
SELECT
    c.customer_state,
    f.payment_type,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.total_item_value)::numeric, 2) AS total_revenue,
    ROUND(AVG(f.delivery_days)::numeric, 1) AS avg_delivery_days
FROM fact_sales f
JOIN dim_customers c ON f.customer_id = c.customer_id
WHERE f.order_status = 'delivered'
GROUP BY c.customer_state, f.payment_type;
