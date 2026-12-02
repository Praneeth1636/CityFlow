# CityFlow pipeline entry points. Inside Docker: docker compose run --rm jobs make batch
PY ?= python3
export PYTHONPATH := $(CURDIR)/src

# Dataproc (NYU cluster, over SSH): NYU_NETID=<netid> make dataproc
.PHONY: dataproc dataproc-check dataproc-stage dataproc-submit dataproc-pull download bronze silver geo gold export analysis forecast baseline publish figures batch stream-local test lint

download:      ## fetch TLC, MTA and weather data for the study window
	$(PY) -m cityflow.ingest.download --all
bronze:
	$(PY) -m cityflow.batch.bronze
silver:
	$(PY) -m cityflow.batch.silver
geo:
	$(PY) -m cityflow.batch.geo
gold: geo
	$(PY) -m cityflow.batch.gold
analysis:
	$(PY) -m cityflow.analysis.congestion_did
	$(PY) -m cityflow.analysis.weather_effects
forecast:
	$(PY) -m cityflow.ml.forecast
baseline:
	$(PY) -m cityflow.ml.anomaly_baseline
export:        ## small Gold tables + run metadata -> lake/gold/*.csv
	$(PY) -m cityflow.batch.export
publish:
	$(PY) -m cityflow.serving.load_postgres
figures:
	$(PY) -m cityflow.analysis.figures

# order matters: geo writes the station map Gold reads; export feeds analysis
batch: bronze silver gold forecast baseline export analysis publish figures

# Streaming without Kafka: producer writes JSON files, Spark reads the folder
stream-local:
	rm -rf lake/stream_in lake/_checkpoints lake/stream_out
	$(PY) -m cityflow.streaming.producer --sink files --start 2025-06-09 --days 1 --speedup 1800 & \
	$(PY) -m cityflow.streaming.stream_job --source files --sink postgres --run-seconds 150

test:          ## unit + Spark tests (no network, no Docker)
	$(PY) -m pytest -q -m "not integration"

test-integration:  ## needs Kafka on $$KAFKA_BOOTSTRAP and PostgreSQL on $$CITYFLOW_PG_DSN
	$(PY) -m pytest -q -m integration

lint:
	$(PY) -m ruff check src tests dashboard airflow

dataproc-check:   ## can we reach the cluster and HDFS?
	scripts/dataproc/check.sh
dataproc-stage:   ## upload code, reference and raw data to the cluster (HDFS)
	scripts/dataproc/stage.sh
dataproc-submit:  ## run bronze..export with spark-submit on YARN
	scripts/dataproc/submit.sh
dataproc-pull:    ## copy the small exports back to lake/gold
	scripts/dataproc/pull.sh
dataproc: dataproc-check dataproc-stage dataproc-submit dataproc-pull analysis publish figures
