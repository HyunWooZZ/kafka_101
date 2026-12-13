# The brokers' image for Act 5's tiered storage (L18): Strimzi's Kafka image
# plus Aiven's remote storage manager for S3 (tiered-storage-for-apache-
# kafka), which offloads closed log segments to RustFS.
# `scripts/cluster.sh start tiered-storage` builds it and loads it into k3d.
FROM quay.io/strimzi/kafka:1.3.1-kafka-4.3.2
USER root
ARG TS_VERSION=1.2.1
RUN mkdir -p /opt/kafka/plugins/tiered-storage \
 && for p in core s3; do \
      curl -sSfL "https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v${TS_VERSION}/${p}-${TS_VERSION}.tgz" \
        | tar xz --strip-components=1 -C /opt/kafka/plugins/tiered-storage; \
    done
USER 1001
