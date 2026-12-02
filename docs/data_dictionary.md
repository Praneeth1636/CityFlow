# Data dictionary

All times are America/New_York. `service` is `yellow`, `green` or `fhvhv` (Uber/Lyft/Via).
`zone_id` is the TLC taxi zone (1–263; 264/265 are "unknown"). The CRZ is Manhattan's
Congestion Relief Zone (south of 60th St).

## Lake layers (Parquet, `CITYFLOW_LAKE_URI`)

| Layer | Table | Grain | Notes |
|---|---|---|---|
| Bronze | `bronze/trips_{yellow,green,fhvhv}` | one raw trip | Partitioned by `source_month`; original columns, types unified across months (schema drift) |
| Bronze | `bronze/weather_hourly`, `bronze/subway_hourly_borough`, `bronze/subway_daily_station`, `bronze/taxi_zones` | hour / station-day | Landed as delivered |
| Silver | `silver/trips` | one clean trip | One schema for all services; trips failing the six quality rules are dropped and counted in `_meta/pipeline_quality.json` |
| Gold | `gold/zone_hour` | zone × hour × service | Pickups, drop-offs, minutes, fare; the forecasting input |
| Gold | other tables | see below | Also exported as CSV |
| Meta | `_meta/runs/*.json` | one pipeline stage run | Stage, rows in/out, seconds, status |

Quality rules (Silver, `batch/silver.py`, thresholds in `config.py`): pickup inside the
month of the file; both zones known (1–263); duration 1–180 minutes; distance 0.01–100
miles; implied speed at most 80 mph; fare $0–$1,000.

## Exported tables (CSV, `CITYFLOW_EXPORT_URI`, default `lake/gold`)

| Table | Rows (real run) | Grain | Columns |
|---|---|---|---|
| `crz_zones` | 265 | zone | `in_crz_by_fee` (inferred from the share of trips charged the CBD fee), `in_crz` (after manual fixes for zones 12 and 232), `fee_share`, `intra_trips`, borough, zone name |
| `zone_day` | 171,510 | zone × date × service | `pickups`, `dropoffs`, `avg_minutes_from`, `avg_fare_from` |
| `segment_hour` | 65,877 | segment × service × date × hour | `trips`, `miles`, `minutes`, `median_speed_mph`, `avg_total_paid`, `avg_cbd_fee`; segments: inside CRZ, rest of Manhattan, other |
| `flow_day` | 2,665 | flow × service × date | Trips into, out of and within the CRZ; `avg_total_paid` |
| `citywide_hour` | 18,903 | hour × service | Trips, minutes, median speed, Central Park weather, subway entries |
| `station_day` | 152,550 | subway station × date | `ridership`, the taxi zone the station sits in, `in_crz` |
| `top_zones` | 15 | zone | Busiest zones by yellow + green pickups |
| `hour_profile` | 168 | weekday × hour | Average trips per week (`dow` 0 = Monday) |
| `anomaly_baseline` | 38,194 | zone × weekday × hour | Mean and std of 15-minute pickups; used by the streaming job's z-scores |
| `forecast_test_h{1,2,3}` | 146,880 each | zone × hour | `target` (actual pickups h hours later), `prediction` (GBT), `baseline` (same hour last week) |
| `pipeline_quality.json` | – | source month | Rows in, rejected per rule, rows out |
| `results_forecast.json` | – | horizon | MAE, RMSE, WAPE, MAPE for GBT and baseline; per segment; feature importance |
| `_pipeline_runs.jsonl` | – | stage run | All `_meta/runs` records in one file |

## PostgreSQL (`sql/schema.sql`)

Serving tables `zones`, `zone_day`, `segment_day`, `citywide_hour`, `forecasts`,
`pipeline_runs` and `data_quality`, plus the streaming outputs: `live_zone_window` (live
15-minute counts per zone), `alerts` (level-adjusted z-score of 4 or more, with at least
20 trips) and `stream_batches` (one row per micro-batch).
