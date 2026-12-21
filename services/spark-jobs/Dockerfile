# Java 17: aws-msk-iam-auth 2.3.x (S1 on Amazon MSK with IAM auth) is compiled for Java 17;
# the default 3.5.3-python3 image runs Java 11 and fails with UnsupportedClassVersionError.
FROM apache/spark:3.5.3-java17-python3

USER root
WORKDIR /opt/project

# spark-submit runs as the non-root `spark` user. Create a writable Ivy cache
# for package resolution.
RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars \
    && chown -R spark:spark /home/spark

# Shared Spark defaults (Delta, Kafka and S3A packages). Compose bind-mounts the
# same directory over this copy, so edits apply without a rebuild.
COPY conf/spark-defaults.conf /opt/project/services/spark-jobs/conf/spark-defaults.conf
ENV PYTHONPATH=/opt/project/services/spark-jobs \
    SPARK_CONF_DIR=/opt/project/services/spark-jobs/conf

# Resolve the packages once at build time (hadoop-aws pulls a ~300 MB AWS SDK
# bundle, aws-msk-iam-auth pulls AWS SDK v2), so containers start without
# downloading them.
#
# Maven Central can drop connections mid-download (SSL handshake reset,
# connection refused). Two safeguards keep one dropped request from wasting
# the whole step:
#   - Ivy downloads into a BuildKit cache mount that survives failed builds,
#     so a rebuild only fetches what is still missing;
#   - the resolve is retried up to 5 times inside the same step.
# The result is then copied into the image's own Ivy directory, which
# spark-defaults.conf points at.
RUN --mount=type=cache,id=agristream-ivy,target=/tmp/ivy-build \
    echo "" > /tmp/warmup.py \
    && ok=0 \
    && for attempt in 1 2 3 4 5; do \
         echo "Resolving Spark packages (attempt $attempt/5)"; \
         if /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy-build /tmp/warmup.py; then ok=1; break; fi; \
         sleep $((attempt * 10)); \
       done \
    && [ "$ok" = 1 ] \
    && cp -a /tmp/ivy-build/cache/. /home/spark/.ivy2/cache/ \
    && cp -a /tmp/ivy-build/jars/. /home/spark/.ivy2/jars/ \
    && chown -R spark:spark /home/spark/.ivy2 \
    && rm /tmp/warmup.py

USER spark
