-- Create database
CREATE DATABASE IF NOT EXISTS cinema;

-- Raw events table with MergeTree engine
CREATE TABLE IF NOT EXISTS cinema.movie_events (
    event_id String,
    user_id String,
    movie_id String,
    event_type Enum8('VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3, 'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6),
    timestamp DateTime64(3),
    device_type Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4),
    session_id String,
    progress_seconds Nullable(UInt32),
    ingestion_time DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (user_id, timestamp, event_type)
SETTINGS index_granularity = 8192;

-- Kafka Engine table for consuming events
CREATE TABLE IF NOT EXISTS cinema.movie_events_kafka (
    event_id String,
    user_id String,
    movie_id String,
    event_type String,
    timestamp Int64,
    device_type String,
    session_id String,
    progress_seconds Nullable(Int32)
)
ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka-1:9092,kafka-2:9092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 3,
    kafka_max_block_size = 1048576;

-- Materialized View to move data from Kafka to MergeTree
CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.movie_events_mv
TO cinema.movie_events
AS SELECT
    event_id,
    user_id,
    movie_id,
    CAST(event_type AS Enum8('VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3, 'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6)) AS event_type,
    fromUnixTimestamp64Milli(timestamp) AS timestamp,
    CAST(device_type AS Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4)) AS device_type,
    session_id,
    CAST(progress_seconds AS Nullable(UInt32)) AS progress_seconds
FROM cinema.movie_events_kafka;

-- ==================== AGGREGATION TABLES ====================

-- DAU (Daily Active Users)
CREATE TABLE IF NOT EXISTS cinema.dau_daily (
    date Date,
    unique_users UInt64,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY date;

-- Average watch time
CREATE TABLE IF NOT EXISTS cinema.avg_watch_time_daily (
    date Date,
    avg_progress_seconds Float64,
    total_finished_views UInt64,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY date;

-- Top movies by views
CREATE TABLE IF NOT EXISTS cinema.top_movies_daily (
    date Date,
    movie_id String,
    view_count UInt64,
    rank UInt32,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (date, rank);

-- Conversion rate (VIEW_FINISHED / VIEW_STARTED)
CREATE TABLE IF NOT EXISTS cinema.conversion_daily (
    date Date,
    started_count UInt64,
    finished_count UInt64,
    conversion_rate Float64,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY date;

-- Retention cohorts
CREATE TABLE IF NOT EXISTS cinema.retention_cohorts (
    cohort_date Date,
    day_number UInt32,
    retained_users UInt64,
    cohort_size UInt64,
    retention_rate Float64,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (cohort_date, day_number);

-- User first activity (for retention calculation)
CREATE TABLE IF NOT EXISTS cinema.user_first_activity (
    user_id String,
    first_activity_date Date,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY user_id;

-- User activity by day (for retention)
CREATE TABLE IF NOT EXISTS cinema.user_activity_daily (
    user_id String,
    activity_date Date,
    computed_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (user_id, activity_date);
