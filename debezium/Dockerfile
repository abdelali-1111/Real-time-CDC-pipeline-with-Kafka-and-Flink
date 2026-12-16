FROM alpine:3.20 AS avro-converter

ARG CONFLUENT_VERSION=7.7.1

RUN apk add --no-cache ca-certificates curl unzip \
    && curl -fsSL \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${CONFLUENT_VERSION}/confluentinc-kafka-connect-avro-converter-${CONFLUENT_VERSION}.zip" \
      -o /tmp/avro-converter.zip \
    && unzip -q /tmp/avro-converter.zip -d /tmp/avro-converter \
    && mkdir -p /avro-converter \
    && cp /tmp/avro-converter/confluentinc-kafka-connect-avro-converter-${CONFLUENT_VERSION}/lib/*.jar /avro-converter/

FROM quay.io/debezium/connect:2.7.3.Final

COPY --from=avro-converter /avro-converter/ /kafka/connect/confluent-avro/
