FROM apache/spark:3.5.5-python3 AS spark_dist
FROM python:3.12.10-slim-bookworm
COPY --from=spark_dist /opt/spark /opt/spark
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps && rm -rf /var/lib/apt/lists/*
USER root
ENV SPARK_HOME=/opt/spark PATH="/opt/spark/bin:$PATH" PYSPARK_PYTHON=python3
WORKDIR /app
COPY api/requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt
# Install the Kafka connector and its dependencies while building.
COPY streaming/install_connectors.py /tmp/install_connectors.py
RUN python3 /tmp/install_connectors.py
COPY streaming/check_runtime.py /tmp/check_runtime.py
RUN /opt/spark/bin/spark-submit --master "local[1]" --driver-memory 512m /tmp/check_runtime.py
COPY common /app/common
COPY schemas /app/schemas
COPY streaming /app/streaming
COPY batch /app/batch
COPY storefront/products.json /app/storefront/products.json
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "512m", "--conf", "spark.ui.enabled=false"]
CMD ["/app/streaming/jobs/raw_events_job.py"]
