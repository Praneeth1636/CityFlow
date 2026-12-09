# CityFlow: NYC Mobility Analytics and Demand Prediction

[![CI](https://github.com/Praneeth1636/CityFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Praneeth1636/CityFlow/actions/workflows/ci.yml)

**Team:** Likhith Vardhan Goruputi (lvg8030), Praneeth Kadem (pk3206), Nihal Ajayakumar (na4132), Bhavana Peruri (bp2847)

CityFlow combines NYC taxi, Uber/Lyft, subway and weather data in one batch and streaming pipeline. It answers three questions:

1. What did congestion pricing (tolling started on 5 Jan 2025) do to car trips, travel speed and subway use in Manhattan's Congestion Relief Zone?
2. How do weather and holidays move demand?
3. How many trips will each taxi zone see in the next 1 to 3 hours? Which zones are behaving abnormally right now?

## Results at a glance

Study window: 5 Jan – 30 Jun 2025 vs the same days of 2024 (Uber/Lyft: January only). 85.1 M raw trip records, 80.3 M after quality rules.

| Question | Result |
|---|---|
| Did the toll speed up traffic in the zone? | **Yes, modestly**: taxi trips inside the zone +3.1% faster relative to the rest of Manhattan (95% CI +1.6 to +4.8); Uber/Lyft +3.9% (January only). Possibly a lower bound if the comparison area also sped up (its raw speed moved −0.5%). |
| Did it change taxi trips into the zone? | **No robust evidence either way.** The sign depends on the comparison group: +3.3% vs the rest of Manhattan (daily totals, CI +1.4 to +5.3), −1.1% zone by zone (CI −6.2 to +4.3), −17.0% vs zones outside Manhattan (CI −20.2 to −13.6). |
| Is the comparison valid? | The zone/rest-of-Manhattan gap rises through the spring in **both** years (shape correlation 0.98), so it is seasonal and the same-month comparison removes it. But the 2025 premium shrinks from +4.4% in January to +0.7% in June, and without 2023 data a year-over-year trend can't be ruled out. |
| Uber/Lyft (riders pay $1.50)? | −3.4% pickups in the zone (CI −8.3 to +1.7): January only, not significant. Uber/Lyft carry 86% of January trips in our data, so this is the biggest gap in the study. |
| Did riders switch to the subway? | **Inconclusive.** MTA data counts entries only: a commuter who switches to the subway to reach the zone enters outside it, so this test cannot see the shift. The two estimators also disagree (−1.0% zone totals, +9.3% station by station; neither significant). |
| Weather (HAC standard errors, rain excludes snow) | Rain: taxi trips +6.2%, taxi speed −3.3%, subway −2.1%; heavy rain: subway −9.3%; holidays: subway −26%, taxi speed +15% |
| Forecasting (Spark MLlib) | 1 h ahead: MAE 5.46 trips/zone-hour, **3.6% better than the best simple baseline** (a blend of last hour and same hour last week, MAE 5.66) and 18.2% better than "same hour last week" alone. 2 h: 10.8% better than the best baseline; 3 h: 11.2%. |
| Live stream | Full-day replay (116,451 events): 16 alerts (15 surges, 1 drop). Flagged the Tony Awards after-show rush in Midtown at about 10× normal demand. |

![Toll effects](reports/figures/fig_toll_effects.png)
![Architecture](reports/figures/fig_architecture.png)
![Where taxi demand moved](reports/figures/fig_change_map.png)
![Forecast vs actual](reports/figures/fig_forecast_example.png)

All numbers come from `reports/results_*.json`; charts are in `reports/figures/`, and the small Gold tables behind them are in `lake/gold/*.csv`.

**Deliverables:** [business report (PDF)](docs/CityFlow_Report.pdf) · [presentation (PowerPoint)](docs/CityFlow_Presentation.pptx) · [presentation (PDF)](docs/CityFlow_Slides.pdf)

### Status

- Batch pipeline (Bronze → Silver → Gold → export), congestion study, weather analysis, 1/2/3-hour forecasts, anomaly baseline, PostgreSQL serving and dashboard: **run end to end on the real data**.
- Airflow 2.10.3: the DAG loads with no import errors; CI builds the Docker image, imports the DAG inside it and checks that each task's interpreter exists. Each monthly run sets `CITYFLOW_LATEST_MONTH`, which moves the study window and the forecast split forward with the new data.
- Kafka → Spark Structured Streaming → PostgreSQL, the Airflow DAG and the Docker images are exercised by GitHub Actions on every push (see the CI badge and `.github/workflows/ci.yml`).
- **Ran end to end on the NYU Dataproc cluster** (YARN + HDFS): Bronze → Silver → Gold → 3 GBT forecasts → baseline → export on all 85.1 M trips. Row counts are identical to the local run, heavy stages run ~2× faster, and forecast accuracy matches within 1% ([docs/dataproc.md](docs/dataproc.md)).
- 132 automated tests (131 unit and pipeline tests on synthetic data that reproduces the real files' quirks, plus a Kafka integration test). Locally 127 pass and 4 skip when PostgreSQL and Airflow aren't installed; CI runs them all.

## Architecture

```
 TLC trip files ─┐                    ┌─ Bronze (raw Parquet, partitioned by month)
 MTA ridership  ─┼─ Airflow (monthly) ┼─ Silver (one clean trips table + quality log)  ── PySpark / Spark SQL
 Open-Meteo     ─┘    download →      └─ Gold (zone-hour, zone-day, segments, flows)
                                                     │
                     ┌───────────────────────────────┼─────────────────────────┐
                     ▼                               ▼                         ▼
        Congestion-pricing DiD         Spark MLlib GBT forecast       Anomaly baseline
        Weather/holiday effects        (1, 2, 3 h ahead)              (zone × weekday × hour)
                     │                               │                         │
                     └──────────────► PostgreSQL ◄───┴──── Spark Structured Streaming ◄── Kafka ◄── trip replay producer
                                          │                (15-min windows, watermark, z-scores)
                                          ▼
                                 Streamlit dashboard
```

| Technology | Where | Why it is needed |
|---|---|---|
| PySpark / Spark SQL | `batch/` | ~80M trip rows in the study window, and 1B+ in the full history. Joins and aggregations need to scale out. |
| Parquet lakehouse (Bronze/Silver/Gold) | `lake/` | Columnar, partitioned and replayable. Months are rebuilt independently. |
| Spark MLlib | `ml/forecast.py` | Gradient-boosted trees trained on 1M+ zone-hour rows without sampling. |
| Kafka | `streaming/producer.py` | Durable, replayable event log, keyed by zone. Several consumers can read the same stream. |
| Spark Structured Streaming | `streaming/stream_job.py` | Event-time windows, a watermark for late data, and exactly-once checkpoints. |
| Airflow | `airflow/dags/` | Runs the monthly ingest → Bronze → Silver → Gold → models → publish chain, with retries. |
| PostgreSQL | `sql/schema.sql` | Indexed serving layer for small aggregated outputs. |
| Streamlit + Plotly | `dashboard/app.py` | Executive dashboard: maps, toll impact, forecasts, live alerts and pipeline health. |
| Docker Compose | `docker-compose.yml` | Identical environment for the team and graders. Run `--scale spark-worker=N` to scale out. |

## Run it

### Option A: Docker (full stack)

```bash
# 1. put the raw files in data/raw/ (see "Data" below), or download them:
docker compose run --rm jobs make download

# 2. build the image once, then start Postgres, Kafka, the Spark cluster, Airflow and the dashboard
cp .env.example .env          # set AIRFLOW_ADMIN_PASSWORD and the Postgres password here
docker compose build image
docker compose up -d

# 3. run the batch pipeline once (or trigger the DAG "cityflow_monthly_batch" in Airflow)
docker compose --profile jobs run --rm jobs make batch

# 4. live demo: replay June 2025 trips through Kafka into Spark Streaming
#    (the stream job creates the Kafka topic if needed and reads it from the first event,
#     so it catches the whole day from midnight whichever service starts first)
docker compose --profile stream up -d stream producer
```

| UI | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Airflow (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env`) | http://localhost:8080 |
| Spark master | http://localhost:8081 |

### Option B: Laptop without Docker

Requires Python 3.10+, Java 17 and a local PostgreSQL. Set `CITYFLOW_PG_DSN` to point at it.

```bash
pip install -r requirements.txt
make batch            # Bronze → Silver → Gold → analysis → forecast → publish
make stream-local     # streaming without Kafka: file source, same Spark logic
streamlit run dashboard/app.py
make test
```

If PostgreSQL isn't running, the dashboard falls back to the Gold files. Copy `.env.example` to `.env` to change passwords or locations.

### Option C: NYU Dataproc cluster

```bash
export NYU_NETID=<your netid>
make dataproc         # stage to HDFS, spark-submit on YARN, pull exports, then analysis locally
```

Details, and what runs where: [docs/dataproc.md](docs/dataproc.md).

## Testing and CI

| Command | What it covers |
|---|---|
| `make test` | Unit and pipeline tests: Bronze → Silver → Gold → export on synthetic TLC/MTA/weather files with real quirks (bad timestamps, negative fares, schema drift, DST), the DiD estimators, forecasting, streaming windows and alerts, PostgreSQL loading, dashboard, Dataproc entry point |
| `make test-integration` | Kafka producer → Kafka → Spark Structured Streaming → PostgreSQL alerts (needs a broker; runs in CI) |
| `make lint` | ruff |

GitHub Actions runs four jobs on every push: tests (with PostgreSQL), Kafka streaming, Airflow DAG checks (`airflow dags list`, `tasks list`) and Docker build + compose health.

## Limitations

- **No 2023 data.** The design compares the same months of 2024 and 2025. That removes seasonality, but a trend running across both years would be read as a toll effect.
- **Trip counts are not robust to the comparison group** (see the table above). We report the toll's effect on trips as unresolved, not as "no effect".
- **Uber/Lyft is January only** (two FHVHV files, ~40 M rows), although they carry 86% of the trips in those months.
- **Subway entries can't measure a switch into the zone**, because riders enter at their origin station.
- **Speed spillover:** if lighter traffic in the zone also sped up the rest of Manhattan, the speed effect is understated.
- **Forecast gain is small at 1 hour**: most of the skill comes from simply combining the last hour with the same hour last week; the model adds 3.6% on top of that at 1 h and about 11% at 2–3 h.

## Data (study window)

| File(s) in `data/raw/` | Source | Content |
|---|---|---|
| `yellow_tripdata_YYYY-MM.parquet`, `green_tripdata_…` | NYC TLC | Jan–Jun 2024 and Jan–Jun 2025 |
| `fhvhv_tripdata_2024-01.parquet`, `…2025-01` | NYC TLC | Uber/Lyft/Via, January before and after the toll |
| `taxi_zone_lookup.csv`, `taxi_zones.zip` | NYC TLC | 263 zones and their shapes |
| `subway_hourly_borough_*.csv`, `subway_station_day_*.csv` | MTA (data.ny.gov) | Aggregated server-side with SoQL |
| `weather_central_park_hourly_*.csv` | Open-Meteo archive | Hourly temperature, precipitation and snow at Central Park |

`python -m cityflow.ingest.download --all` fetches all of these.

## Repository map

```
src/cityflow/
  config.py              paths, study windows, quality thresholds
  fs.py                  one file API for local, hdfs:// and gs:// paths (Hadoop FileSystem)
  spark_utils.py         Spark session + per-stage run metrics (lake/_meta/runs)
  ingest/download.py     source downloads (TLC, data.ny.gov SoQL, Open-Meteo)
  batch/bronze.py        raw → Bronze, schema drift handling
  batch/silver.py        conform yellow/green/FHV into one schema + 6 data-quality rules
  batch/geo.py           zone shapes/centroids, subway station → taxi zone spatial join
  batch/gold.py          CRZ inference, zone-hour/day, speed segments, flows, citywide-hour
  batch/export.py        small Gold tables, forecasts and run log → CSV/JSON for analysis and serving
  analysis/congestion_did.py   difference-in-differences + event study
  analysis/weather_effects.py  weather & holiday regressions, top zones
  analysis/figures.py    report charts
  ml/forecast.py         MLlib GBT 1/2/3h forecast vs seasonal-naive baseline
  ml/anomaly_baseline.py zone × weekday × hour 15-min demand mean/std
  streaming/producer.py  trip replay → Kafka (or files), with late events
  streaming/stream_job.py Structured Streaming windows, z-scores, alerts → Postgres
  serving/               Postgres schema loader and upserts
airflow/dags/cityflow_batch.py
scripts/dataproc/       cluster entry point and SSH/HDFS stage, submit, pull scripts
docs/                   Dataproc guide, data dictionary
.github/workflows/ci.yml
dashboard/app.py
tests/
```
