SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.state.ttl' = '30 d';
SET 'execution.checkpointing.interval' = '30 s';

CREATE CATALOG lakehouse WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://iceberg-rest:8181',
    'warehouse' = 's3://${MINIO_BUCKET}/',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = 'http://minio:9000',
    's3.access-key-id' = '${MINIO_ROOT_USER}',
    's3.secret-access-key' = '${MINIO_ROOT_PASSWORD}',
    's3.path-style-access' = 'true',
    'client.region' = 'us-east-1'
);

CREATE DATABASE IF NOT EXISTS lakehouse.ecommerce;

CREATE TABLE customers (
    customer_id INT NOT NULL,
    full_name STRING NOT NULL,
    email STRING NOT NULL,
    city STRING NOT NULL,
    created_at STRING,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.public.customers',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-ecommerce-customers',
    'scan.startup.mode' = 'earliest-offset',
    'key.format' = 'avro-confluent',
    'key.fields' = 'customer_id',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'debezium-avro-confluent',
    'value.debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE orders (
    order_id INT NOT NULL,
    customer_id INT NOT NULL,
    product_name STRING NOT NULL,
    quantity INT NOT NULL,
    total_amount DOUBLE NOT NULL,
    status STRING NOT NULL,
    updated_at STRING,
    event_time AS TO_TIMESTAMP(
        CONCAT(
            SUBSTRING(updated_at, 1, 19),
            '.',
            CASE
                WHEN SUBSTRING(updated_at, 20, 1) = '.'
                    THEN RPAD(
                        REGEXP_EXTRACT(updated_at, '[.]([0-9]{1,3})', 1),
                        3,
                        '0'
                    )
                ELSE '000'
            END,
            'Z'
        ),
        'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''
    ),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.public.orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-ecommerce-orders',
    'scan.startup.mode' = 'earliest-offset',
    'key.format' = 'avro-confluent',
    'key.fields' = 'order_id',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'debezium-avro-confluent',
    'value.debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE orders_cdc_events (
    `before` ROW<
        order_id INT,
        customer_id INT,
        product_name STRING,
        quantity INT,
        total_amount DOUBLE,
        status STRING,
        updated_at STRING
    >,
    `after` ROW<
        order_id INT,
        customer_id INT,
        product_name STRING,
        quantity INT,
        total_amount DOUBLE,
        status STRING,
        updated_at STRING
    >,
    op STRING,
    ts_ms BIGINT,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.public.orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-ecommerce-orders-history',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE orders_metrics (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    city STRING,
    revenue DOUBLE,
    order_count BIGINT,
    PRIMARY KEY (window_start, window_end, city) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'orders-metrics-1m',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'value.format' = 'json'
);

CREATE TABLE orders_dlq (
    order_id INT,
    customer_id INT,
    product_name STRING,
    quantity INT,
    total_amount DOUBLE,
    status STRING,
    updated_at STRING,
    error_reason STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'orders-dlq',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'value.format' = 'json'
);

CREATE TABLE orders_metrics_clickhouse_cdc (
    window_start TIMESTAMP(3) NOT NULL,
    window_end TIMESTAMP(3) NOT NULL,
    city STRING NOT NULL,
    total_revenue DOUBLE NOT NULL,
    order_count BIGINT NOT NULL,
    PRIMARY KEY (window_start, window_end, city) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-metrics-clickhouse-cdc',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'key.fields' = 'window_start;window_end;city',
    'value.format' = 'debezium-json'
);

CREATE TABLE orders_dlq_clickhouse (
    event_id STRING NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    order_id INT NOT NULL,
    customer_id INT,
    product_name STRING,
    quantity INT,
    total_amount DOUBLE,
    status STRING,
    updated_at STRING,
    error_reason STRING NOT NULL,
    version BIGINT NOT NULL
) WITH (
    'connector' = 'clickhouse',
    'url' = 'http://clickhouse:8123',
    'username' = '${CLICKHOUSE_USER}',
    'password' = '${CLICKHOUSE_PASSWORD}',
    'database' = 'ecommerce_analytics',
    'table' = 'orders_dlq',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '5s'
);

CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.orders_history (
    event_id STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    event_time TIMESTAMP(3),
    operation STRING,
    order_id INT,
    customer_id INT,
    product_name STRING,
    quantity INT,
    total_amount DOUBLE,
    status STRING,
    updated_at STRING,
    before_status STRING,
    before_customer_id INT,
    before_product_name STRING,
    before_quantity INT,
    before_total_amount DOUBLE,
    before_updated_at STRING
) WITH (
    'format-version' = '2',
    'write.distribution-mode' = 'hash'
);

CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.revenue_metrics_current (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    city STRING,
    total_revenue DOUBLE,
    order_count BIGINT,
    PRIMARY KEY (window_start, window_end, city) NOT ENFORCED
) WITH (
    'format-version' = '2',
    'write.upsert.enabled' = 'true',
    'write.distribution-mode' = 'hash'
);

CREATE TEMPORARY VIEW paid_orders_by_city AS
SELECT
    o.window_start,
    o.window_end,
    c.city,
    SUM(o.total_amount) AS total_revenue,
    COUNT(*) AS order_count
FROM TABLE(
    TUMBLE(
        TABLE orders,
        DESCRIPTOR(event_time),
        INTERVAL '1' MINUTE
    )
) AS o
JOIN customers AS c
    ON o.customer_id = c.customer_id
WHERE o.status = 'PAID'
  AND o.total_amount > 0
GROUP BY o.window_start, o.window_end, c.city;

BEGIN STATEMENT SET;

INSERT INTO orders_metrics
SELECT
    window_start,
    window_end,
    city,
    total_revenue,
    order_count
FROM paid_orders_by_city;

INSERT INTO orders_metrics_clickhouse_cdc
SELECT
    window_start,
    window_end,
    city,
    total_revenue,
    order_count
FROM paid_orders_by_city;

INSERT INTO lakehouse.ecommerce.revenue_metrics_current
SELECT
    window_start,
    window_end,
    city,
    total_revenue,
    order_count
FROM paid_orders_by_city;

INSERT INTO orders_dlq
SELECT
    order_id,
    customer_id,
    product_name,
    quantity,
    total_amount,
    status,
    updated_at,
    'total_amount must be greater than zero' AS error_reason
FROM orders
WHERE total_amount <= 0;

INSERT INTO orders_dlq_clickhouse
SELECT
    CONCAT(CAST(kafka_partition AS STRING), '-', CAST(kafka_offset AS STRING)) AS event_id,
    kafka_partition,
    kafka_offset,
    COALESCE(cdc.`after`.order_id, cdc.`before`.order_id) AS order_id,
    COALESCE(cdc.`after`.customer_id, cdc.`before`.customer_id) AS customer_id,
    COALESCE(cdc.`after`.product_name, cdc.`before`.product_name) AS product_name,
    COALESCE(cdc.`after`.quantity, cdc.`before`.quantity) AS quantity,
    COALESCE(cdc.`after`.total_amount, cdc.`before`.total_amount) AS total_amount,
    COALESCE(cdc.`after`.status, cdc.`before`.status) AS status,
    COALESCE(cdc.`after`.updated_at, cdc.`before`.updated_at) AS updated_at,
    'total_amount must be greater than zero' AS error_reason,
    kafka_offset AS version
FROM orders_cdc_events AS cdc
WHERE COALESCE(cdc.`after`.total_amount, cdc.`before`.total_amount) <= 0;

INSERT INTO lakehouse.ecommerce.orders_history
SELECT
    CONCAT(CAST(kafka_partition AS STRING), '-', CAST(kafka_offset AS STRING)) AS event_id,
    kafka_partition,
    kafka_offset,
    CAST(kafka_timestamp AS TIMESTAMP(3)) AS event_time,
    op AS operation,
    COALESCE(cdc.`after`.order_id, cdc.`before`.order_id) AS order_id,
    COALESCE(cdc.`after`.customer_id, cdc.`before`.customer_id) AS customer_id,
    COALESCE(cdc.`after`.product_name, cdc.`before`.product_name) AS product_name,
    COALESCE(cdc.`after`.quantity, cdc.`before`.quantity) AS quantity,
    COALESCE(cdc.`after`.total_amount, cdc.`before`.total_amount) AS total_amount,
    COALESCE(cdc.`after`.status, cdc.`before`.status) AS status,
    COALESCE(cdc.`after`.updated_at, cdc.`before`.updated_at) AS updated_at,
    cdc.`before`.status AS before_status,
    cdc.`before`.customer_id AS before_customer_id,
    cdc.`before`.product_name AS before_product_name,
    cdc.`before`.quantity AS before_quantity,
    cdc.`before`.total_amount AS before_total_amount,
    cdc.`before`.updated_at AS before_updated_at
FROM orders_cdc_events AS cdc;

END;
