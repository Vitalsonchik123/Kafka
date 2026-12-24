CREATE DATABASE IF NOT EXISTS kafka_labs;
USE kafka_labs;

CREATE TABLE IF NOT EXISTS dim_movies (
    movie_id UInt64,
    title String,
    genres String,
    original_language String,
    release_year UInt16,
    vote_average Float32,
    popularity Float32,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree
ORDER BY movie_id;

CREATE TABLE IF NOT EXISTS fact_events (
    event_id String,
    user_id String,
    event_type LowCardinality(String),
    movie_id UInt64,
    ab_group LowCardinality(String),
    device LowCardinality(String),
    hour UInt8,
    ts String,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree
ORDER BY (user_id, event_id);

CREATE TABLE IF NOT EXISTS fact_recommendations (
    recommendation_id String,
    event_id String,
    user_id String,
    source_movie_id UInt64,
    ab_group LowCardinality(String),
    strategy LowCardinality(String),
    engine_latency_ms Float32,
    n_recommendations UInt16,
    ts String,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree
ORDER BY (user_id, recommendation_id);

CREATE VIEW IF NOT EXISTS user_activity AS
SELECT user_id,
       count() AS total_events,
       countIf(event_type='view') AS views,
       countIf(event_type='like') AS likes,
       countIf(event_type='search') AS searches
FROM fact_events FINAL
GROUP BY user_id;

CREATE VIEW IF NOT EXISTS recommendation_stats AS
SELECT strategy,
       count() AS total_recommendations,
       avg(engine_latency_ms) AS avg_latency_ms,
       avg(n_recommendations) AS avg_n_recommendations
FROM fact_recommendations FINAL
GROUP BY strategy;

CREATE TABLE IF NOT EXISTS iot_windows (
    device_id String,
    window_start DateTime,
    window_end DateTime,
    n UInt32,
    anomalies UInt32,
    avg_temp Float64,
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree
ORDER BY (device_id, window_start);
