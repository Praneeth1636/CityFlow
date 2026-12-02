# CityFlow pipeline entry points. Inside Docker: docker compose run --rm jobs make batch
PY ?= python3
export PYTHONPATH := $(CURDIR)/src

.PHONY: download bronze silver geo gold analysis forecast baseline publish batch stream-local test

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
	$(PY) -m cityflow.ml.forecast --horizons 1,3
baseline:
	$(PY) -m cityflow.ml.anomaly_baseline
publish:
	$(PY) -m cityflow.serving.load_postgres
figures:
	$(PY) -m cityflow.analysis.figures

batch: bronze silver gold analysis forecast baseline publish figures

# Streaming without Kafka: producer writes JSON files, Spark reads the folder
stream-local:
	rm -rf lake/stream_in lake/_checkpoints lake/stream_out
	$(PY) -m cityflow.streaming.producer --sink files --start 2025-06-09 --days 1 --speedup 1800 & \
	$(PY) -m cityflow.streaming.stream_job --source files --sink postgres --run-seconds 150

test:
	$(PY) -m pytest -q tests
