# Dataproc run outputs

These CSVs were produced by the full pipeline on the NYU Dataproc cluster
(`scripts/run_dataproc.sh`, NetID pk3206). They are not committed, because
together they were about 890,000 lines and the same tables are rebuilt by
`make export` (the dashboard copies live in `lake/gold/`). This manifest records
what the run produced, so the result can be checked without storing the files.

| File | Rows | Size | SHA-256 (first 16) |
|---|---:|---:|---|
| anomaly_baseline.csv | 38,194 | 1.1 MB | `6238c525ac3d2968` |
| citywide_hour.csv | 18,903 | 2.0 MB | `f8a95a0b860d3391` |
| crz_zones.csv | 265 | 0.0 MB | `b2d986ddae1171be` |
| flow_day.csv | 2,665 | 0.1 MB | `f2b17dbac928b837` |
| forecast_test_h1.csv | 146,880 | 9.8 MB | `c68de5aa2b0e34bb` |
| forecast_test_h2.csv | 146,880 | 9.8 MB | `e25ef42ce39ab436` |
| forecast_test_h3.csv | 146,880 | 9.8 MB | `16a53059c5b89f8f` |
| hour_profile.csv | 168 | 0.0 MB | `c6023c781ab437fa` |
| segment_hour.csv | 65,877 | 7.9 MB | `3baea0629774e008` |
| station_day.csv | 152,550 | 9.0 MB | `e92c77ac9c72d02a` |
| top_zones.csv | 15 | 0.0 MB | `3236458701defed3` |
| zone_day.csv | 171,510 | 8.9 MB | `7b2d6044366b3e42` |

The run log (`_pipeline_runs.jsonl`), the data-quality report
(`pipeline_quality.json`) and the forecast metrics (`results_forecast.json`) from
that run are kept here as they are small.
