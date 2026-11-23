FROM apache/spark:3.5.3-python3

USER root
WORKDIR /opt/project

# spark-submit runs as the non-root `spark` user. Create a writable Ivy cache
# for --packages dependency resolution.
RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars \
    && chown -R spark:spark /home/spark

# The source and local lakehouse are bind-mounted by Compose. Spark's Kafka
# connector is supplied at runtime with --packages so the image stays small.
ENV PYTHONPATH=/opt/project/services/spark-jobs

USER spark
