# Running CityFlow on the NYU Dataproc cluster

The same pipeline code runs on a laptop and on the cluster. Every storage location
comes from three environment variables, and `cityflow.fs` reads and writes through
Spark's Hadoop FileSystem, so `file://`, `hdfs://` and `gs://` paths all work.

| Variable | Laptop default | On the cluster |
|---|---|---|
| `CITYFLOW_RAW_URI` | `data/raw` | `hdfs:///user/<netid>_nyu_edu/cityflow/raw` |
| `CITYFLOW_LAKE_URI` | `lake` | `hdfs:///user/<netid>_nyu_edu/cityflow/lake` |
| `CITYFLOW_EXPORT_URI` | `lake/gold` | `hdfs:///user/<netid>_nyu_edu/cityflow/exports` |

## How NYU's cluster is reached

Students cannot call `gcloud dataproc jobs submit` and cannot use GCS buckets. The
working path is:

1. SSH to the master node through IAP: `gcloud compute ssh nyu-dataproc-m --zone=us-central1-f --tunnel-through-iap`
2. Store data in HDFS under `/user/<netid>_nyu_edu` (500 GB quota).
3. Run `spark-submit --master yarn` on the master. The cluster has 2 YARN workers and is
   shared, so the scripts use 8 executors at most and run one stage at a time.

## One-time setup

```bash
gcloud auth login                       # your NYU Google account
gcloud config set project hpc-dataproc-19b8
export NYU_NETID=pk3206                 # your own NetID
```

## Run it

```bash
make download                 # (laptop) fetch TLC, weather and subway data into data/raw
make dataproc-stage           # upload the code zip, station->zone map and raw files to HDFS
make dataproc-submit          # bronze, silver, gold, forecast, baseline, export on YARN
make dataproc-pull            # copy the small CSV/JSON exports back to lake/gold
make analysis publish figures # DiD, weather, PostgreSQL and figures run locally
```

Or `make dataproc` for all of it. Stages can be re-run individually, e.g.
`scripts/dataproc/submit.sh gold export`. `stage.sh --fetch` makes the master
download the TLC files itself instead of uploading them from the laptop.

## What runs where

| Step | Where | Why |
|---|---|---|
| Bronze, Silver, Gold, GBT forecasts, anomaly baseline | Cluster (Spark on YARN) | Tens of millions of trips |
| Export | Cluster | Writes small CSV summaries of the Gold tables |
| Geo join (GeoPandas) | Laptop, before staging | Small; GeoPandas is not on the cluster |
| DiD, weather models, figures, PostgreSQL, dashboard | Laptop | Run on the exports, which are small |
| Streaming (Kafka) | Docker Compose | Needs a Kafka broker; the cluster has none for students |

## Run on the NYU cluster (2 Dec 2026)

The batch pipeline ran end to end on `nyu-dataproc-m` (Dataproc 2.3, Spark 3.5.3, YARN,
8 executors × 2 cores × 4 GB) over HDFS, on the full study window. Every row count
matches the local run exactly, so the pipeline is deterministic across environments.

| Stage | Rows (cluster = local) | Cluster, s | Local (1 machine), s |
|---|---|---|---|
| Bronze: yellow taxi (12 files) | 44,415,477 | 39 | 67 |
| Bronze: Uber/Lyft (2 files) | 40,069,596 | 70 | – (landed one month at a time locally) |
| Bronze: green taxi (12 files) | 643,214 | 14 | 7 |
| Silver: quality rules | 85,128,287 in, 4,822,515 rejected | 94 | 189 |
| Silver: clean trips | 80,305,772 | 141 | 168 |
| Gold: zone × hour | 1,668,340 | 93 | 201 |
| Gold: speed segments × hour | 65,877 | 30 | 73 |
| Gold: zone × day | 171,510 | 20 | 33 |
| Gold: CRZ zones inferred | 38 of 265 | 18 | 10 |
| ML: GBT forecast, 1 h ahead | 1,341,504 train rows | 811 | 199 |
| ML: GBT forecast, 2 h ahead | 1,341,504 train rows | 922 | 196 (7 Dec retrain) |
| ML: GBT forecast, 3 h ahead | 1,341,504 train rows | 701 | 177 |
| ML: anomaly baseline | 38,194 | 37 | 18 |
| Export (13 tables, 22 run records) | – | 54 | – |

The heavy shuffles (Silver quality, Gold zone-hour) run about 2× faster on the shared
cluster. Small stages are dominated by job start-up. GBT training is the opposite case:
60 boosting rounds per model, each a short Spark job, so per-job scheduling on a busy
shared YARN cluster costs more than the parallelism saves at 1.3 M rows.

**Forecast accuracy on the cluster** (test set, MAE in trips per zone-hour):

| Horizon | Cluster GBT | Local GBT | Baseline (both) | Cluster gain | Local gain |
|---|---|---|---|---|---|
| 1 h | 5.22 | 5.17 | 6.33 | 17.4% | 18.2% |
| 2 h | 5.43 | 5.40 | 6.33 | 14.1% | 14.6% |
| 3 h | 5.47 | 5.44 | 6.33 | 13.5% | 14.0% |

The baseline (same hour last week) is deterministic and identical to four decimals
(6.3261), which confirms both runs scored exactly the same test rows. The GBT results
differ by under 1%, because tree split candidates are computed per data partition and
the cluster splits the data differently. The cluster
run's metrics are in `reports/dataproc/results_forecast.json`.

**Update (7 Dec 2026).** The model above used the weather and subway counts *at the
target hour*, which a real forecast would not have. The current code uses weather at
the forecast time and subway entries from 24 hours earlier, picks zones from the
training months only, and adds stronger baselines. Retrained locally (1 h / 2 h / 3 h
took 226 s / 196 s / 191 s): MAE 5.46 / 5.68 / 5.80, which is 3.6% / 10.8% / 11.2%
better than the best simple baseline (a blend of the last hour and the same hour last
week). The README and report quote these numbers; the table above is kept as the
record of the cluster run.

## How it was tested

`scripts/dataproc/run.py` is the cluster entry point: it sets the three variables from
`--lake/--raw/--export` and then runs one allowed module. CI and `tests/test_dataproc.py`
check the argument handling, the module allow-list and that the shell scripts parse.
The full chain (bronze to export) was also run through `spark-submit` with the code
shipped as `cityflow.zip`, exactly as the cluster runs it, against synthetic data.
