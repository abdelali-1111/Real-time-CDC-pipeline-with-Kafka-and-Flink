FROM alpine:3.20 AS iceberg-aws

RUN apk add --no-cache ca-certificates curl \
    && curl --fail --location --retry 5 --retry-all-errors --retry-delay 2 \
        https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.7.1/iceberg-aws-bundle-1.7.1.jar \
        --output /iceberg-aws-bundle-1.7.1.jar

FROM flink:1.20.6-scala_2.12-java17

RUN mkdir -p /opt/flink/usrlib

ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/usrlib/
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.20.6/flink-sql-avro-confluent-registry-1.20.6.jar /opt/flink/usrlib/
ADD https://repo.maven.apache.org/maven2/com/clickhouse/flink/flink-connector-clickhouse-1.17/0.3.0/flink-connector-clickhouse-1.17-0.3.0-all.jar /opt/flink/usrlib/
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-metrics-prometheus/1.20.6/flink-metrics-prometheus-1.20.6.jar /opt/flink/lib/
ADD https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar /opt/flink/lib/
ADD https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar /opt/flink/lib/
ADD https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.7.1/iceberg-flink-runtime-1.20-1.7.1.jar /opt/flink/lib/
COPY --from=iceberg-aws /iceberg-aws-bundle-1.7.1.jar /opt/flink/lib/

RUN chmod 644 /opt/flink/lib/*.jar /opt/flink/usrlib/*.jar \
    && chown flink:flink /opt/flink/lib/*.jar /opt/flink/usrlib/*.jar