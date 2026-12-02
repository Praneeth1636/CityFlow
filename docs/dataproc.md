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

## How it was tested

`scripts/dataproc/run.py` is the cluster entry point: it sets the three variables from
`--lake/--raw/--export` and then runs one allowed module. CI and `tests/test_dataproc.py`
check the argument handling, the module allow-list and that the shell scripts parse.
The full chain (bronze to export) was also run through `spark-submit` with the code
shipped as `cityflow.zip`, exactly as the cluster runs it, against synthetic data.
