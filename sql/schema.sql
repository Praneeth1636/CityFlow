-- CityFlow serving layer (PostgreSQL). Only aggregated outputs live here;
-- trip-level data stays in the Parquet lakehouse.

CREATE TABLE IF NOT EXISTS zones (
    zone_id      INT PRIMARY KEY,
    zone         TEXT,
    borough      TEXT,
    service_zone TEXT,
    in_crz       BOOLEAN,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS zone_day (
    zone_id   INT,
    date      DATE,
    service   TEXT,
    pickups   BIGINT,
    dropoffs  BIGINT,
    avg_minutes_from DOUBLE PRECISION,
    avg_fare_from    DOUBLE PRECISION,
    PRIMARY KEY (zone_id, date, service)
);
CREATE INDEX IF NOT EXISTS zone_day_date ON zone_day (date);

CREATE TABLE IF NOT EXISTS segment_day (
    segment   TEXT,
    service   TEXT,
    date      DATE,
    trips     BIGINT,
    speed_mph DOUBLE PRECISION,
    avg_total_paid DOUBLE PRECISION,
    PRIMARY KEY (segment, service, date)
);

CREATE TABLE IF NOT EXISTS citywide_hour (
    hour_ts        TIMESTAMP,
    service        TEXT,
    trips          BIGINT,
    median_speed_mph DOUBLE PRECISION,
    temperature_2m DOUBLE PRECISION,
    precipitation  DOUBLE PRECISION,
    snowfall       DOUBLE PRECISION,
    subway_entries DOUBLE PRECISION,
    PRIMARY KEY (hour_ts, service)
);

CREATE TABLE IF NOT EXISTS forecasts (
    zone_id     INT,
    target_ts   TIMESTAMP,
    horizon_h   INT,
    actual      DOUBLE PRECISION,
    predicted   DOUBLE PRECISION,
    baseline    DOUBLE PRECISION,
    PRIMARY KEY (zone_id, target_ts, horizon_h)
);
CREATE INDEX IF NOT EXISTS forecasts_ts ON forecasts (target_ts);

-- written continuously by Spark Structured Streaming
CREATE TABLE IF NOT EXISTS live_zone_window (
    zone_id      INT,
    window_start TIMESTAMP,
    window_end   TIMESTAMP,
    trips        BIGINT,
    avg_fare     DOUBLE PRECISION,
    expected     DOUBLE PRECISION,
    z_score      DOUBLE PRECISION,
    updated_at   TIMESTAMP DEFAULT now(),
    PRIMARY KEY (zone_id, window_start)
);

CREATE TABLE IF NOT EXISTS alerts (
    zone_id      INT,
    window_start TIMESTAMP,
    kind         TEXT,          -- 'surge' or 'drop'
    trips        BIGINT,
    expected     DOUBLE PRECISION,
    z_score      DOUBLE PRECISION,
    created_at   TIMESTAMP DEFAULT now(),
    PRIMARY KEY (zone_id, window_start, kind)
);

CREATE TABLE IF NOT EXISTS stream_batches (
    query        TEXT,
    batch_id     BIGINT,
    rows_in      BIGINT,
    late_rows    BIGINT,
    max_event_ts TIMESTAMP,
    processed_at TIMESTAMP DEFAULT now(),
    PRIMARY KEY (query, batch_id)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    stage      TEXT,
    started_at TIMESTAMPTZ,
    seconds    DOUBLE PRECISION,
    status     TEXT,
    rows_in    BIGINT,
    rows_out   BIGINT,
    detail     JSONB,
    PRIMARY KEY (stage, started_at)
);

CREATE TABLE IF NOT EXISTS data_quality (
    service       TEXT,
    year_month    TEXT,
    rows_in       BIGINT,
    rows_rejected BIGINT,
    detail        JSONB,
    PRIMARY KEY (service, year_month)
);
