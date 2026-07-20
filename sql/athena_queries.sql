-- ---------------------------------------------------------------------------
-- Athena DDL + sample analytics queries against the gold layer
-- ---------------------------------------------------------------------------

-- Register gold tables (run once; partitions added via MSCK or partition projection)

CREATE EXTERNAL TABLE IF NOT EXISTS analytics.daily_product_metrics (
    product_id          string,
    category            string,
    views               bigint,
    cart_adds           bigint,
    orders              bigint,
    units_sold          bigint,
    revenue             double,
    view_to_order_rate  double
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://<LAKE_BUCKET>/analytics/daily_product_metrics/'
TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.dt.type' = 'date',
    'projection.dt.format' = 'yyyy-MM-dd',
    'projection.dt.range' = '2026-01-01,NOW',
    'storage.location.template' = 's3://<LAKE_BUCKET>/analytics/daily_product_metrics/dt=${dt}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS analytics.daily_category_revenue (
    category    string,
    revenue     double,
    units_sold  bigint,
    orders      bigint
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://<LAKE_BUCKET>/analytics/daily_category_revenue/'
TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.dt.type' = 'date',
    'projection.dt.format' = 'yyyy-MM-dd',
    'projection.dt.range' = '2026-01-01,NOW',
    'storage.location.template' = 's3://<LAKE_BUCKET>/analytics/daily_category_revenue/dt=${dt}/'
);

-- ---------------------------------------------------------------------------
-- Sample queries
-- ---------------------------------------------------------------------------

-- Top 10 products by revenue over the last 7 days
SELECT product_id,
       category,
       SUM(revenue)    AS revenue_7d,
       SUM(units_sold) AS units_7d,
       AVG(view_to_order_rate) AS avg_conversion
FROM analytics.daily_product_metrics
WHERE dt >= date_format(current_date - interval '7' day, '%Y-%m-%d')
GROUP BY product_id, category
ORDER BY revenue_7d DESC
LIMIT 10;

-- Category revenue trend, day over day
SELECT dt,
       category,
       revenue,
       revenue - LAG(revenue) OVER (PARTITION BY category ORDER BY dt) AS dod_change
FROM analytics.daily_category_revenue
WHERE dt >= date_format(current_date - interval '30' day, '%Y-%m-%d')
ORDER BY category, dt;

-- Funnel: overall view → cart → order conversion by day
SELECT dt,
       SUM(views)     AS views,
       SUM(cart_adds) AS cart_adds,
       SUM(orders)    AS orders,
       ROUND(CAST(SUM(orders) AS double) / NULLIF(SUM(views), 0), 4) AS conversion
FROM analytics.daily_product_metrics
GROUP BY dt
ORDER BY dt DESC;
