# The Kafka Connect image for Act 3: Strimzi's Kafka image plus the Apache
# Iceberg sink, Debezium's PostgreSQL source, and Confluent's Avro converter.
# scripts/cluster.sh builds it and loads it into k3d, so neither the lab nor
# CI needs a registry.
FROM maven:3.10.2-eclipse-temurin-21 AS plugins
WORKDIR /build
COPY pom.xml avro-converter.xml ./
# Kafka and SLF4J come with the worker; a second copy in a plugin breaks it.
RUN mvn -q -B dependency:copy-dependencies -DincludeScope=runtime \
      -DexcludeGroupIds=org.apache.kafka,org.slf4j \
      -DoutputDirectory=/plugins/iceberg-sink
RUN mvn -q -B -f avro-converter.xml dependency:copy-dependencies -DincludeScope=runtime \
      -DexcludeGroupIds=org.apache.kafka,org.slf4j \
      -DoutputDirectory=/plugins/avro-converter
ARG DEBEZIUM_VERSION=3.7.1.Final
RUN curl -sSfL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
      | tar xz -C /plugins

# Kafka 4.3.2, not the brokers' 4.4.0: Kafka 4.4 moved AppInfoParser to
# org.apache.kafka.common.utils.internals, and the Iceberg sink (1.12.0, the
# latest) still loads it from its old package. Older Connect workers talk to
# newer brokers fine.
FROM quay.io/strimzi/kafka:1.4.0-kafka-4.3.2
COPY --from=plugins /plugins /opt/kafka/plugins/
USER 1001
