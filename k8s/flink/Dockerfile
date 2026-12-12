# The Flink image for Act 4: Flink 2.3 with the Kafka connector, Avro with
# Schema Registry, and Iceberg's Flink runtime in lib/. scripts/cluster.sh
# builds it and loads it into k3d, like the Connect image.
FROM maven:3.10.2-eclipse-temurin-21 AS lib
WORKDIR /build
COPY pom.xml .
# Flink and SLF4J come with the image; a second copy breaks class loading.
RUN mvn -q -B dependency:copy-dependencies -DincludeScope=runtime -DexcludeTransitive=true \
      -DoutputDirectory=/lib-extra

FROM flink:2.3.1-scala_2.12-java21
COPY --from=lib /lib-extra/ /opt/flink/lib/
