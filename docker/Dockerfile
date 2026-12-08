# One image for every CityFlow service (Spark master/worker, jobs, Airflow,
# Streamlit) so Python and Spark versions always match between driver and
# executors.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
ENV PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/opt/cityflow/src \
    CITYFLOW_HOME=/opt/cityflow \
    PATH="/opt/spark/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends libpq-dev gcc make \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/bin/python3 /usr/local/bin/python   # the base image ships python3 only

COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt pytest ruff

# Airflow, pinned with the official constraints file for Python 3.10
ARG AIRFLOW_VERSION=2.10.3
RUN pip install "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt"

# Pre-fetch the Kafka connector so streaming jobs start offline
RUN /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      --version >/dev/null 2>&1 || true

WORKDIR /opt/cityflow
