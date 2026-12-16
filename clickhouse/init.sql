CREATE DATABASE IF NOT EXISTS ecommerce_analytics;

CREATE TABLE IF NOT EXISTS ecommerce_analytics.revenue_by_city_1m
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    city String,
    total_revenue Float64,
    order_count Int64,
    version Int64 DEFAULT toUnixTimestamp64Milli(window_end)
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, city);

CREATE TABLE IF NOT EXISTS ecommerce_analytics.orders_dlq
(
    event_id String,
    kafka_partition Int32,
    kafka_offset Int64,
    order_id Nullable(Int32),
    customer_id Nullable(Int32),
    product_name Nullable(String),
    quantity Nullable(Int32),
    total_amount Nullable(Float64),
    status Nullable(String),
    updated_at Nullable(String),
    error_reason String,
    version Int64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY event_id;

CREATE TABLE IF NOT EXISTS ecommerce_analytics.revenue_metrics_cdc_kafka
(
    message String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'orders-metrics-clickhouse-cdc',
    kafka_group_name = 'clickhouse-orders-metrics-cdc',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS ecommerce_analytics.revenue_metrics_cdc_consumer
TO ecommerce_analytics.revenue_by_city_1m
AS
SELECT
    parseDateTime64BestEffort(
        JSONExtractString(row_data, 'window_start'),
        3,
        'UTC'
    ) AS window_start,
    parseDateTime64BestEffort(
        JSONExtractString(row_data, 'window_end'),
        3,
        'UTC'
    ) AS window_end,
    JSONExtractString(row_data, 'city') AS city,
    if(op = 'd', 0., JSONExtractFloat(row_data, 'total_revenue')) AS total_revenue,
    if(op = 'd', 0, JSONExtractInt(row_data, 'order_count')) AS order_count,
    toInt64(kafka_offset) AS version
FROM
(
    SELECT
        message,
        _offset AS kafka_offset,
        JSONExtractString(message, 'op') AS op,
        if(
            op = 'd',
            JSONExtractRaw(message, 'before'),
            JSONExtractRaw(message, 'after')
        ) AS row_data
    FROM ecommerce_analytics.revenue_metrics_cdc_kafka
)
WHERE op IN ('c', 'u', 'd', 'r');
