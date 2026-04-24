-- Aggregates table for storing computed metrics
CREATE TABLE IF NOT EXISTS aggregates (
    id SERIAL PRIMARY KEY,
    metric_date DATE NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value JSONB NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    UNIQUE(metric_date, metric_name)
);

-- DAU metrics
CREATE TABLE IF NOT EXISTS dau_metrics (
    id SERIAL PRIMARY KEY,
    metric_date DATE NOT NULL UNIQUE,
    unique_users BIGINT NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Average watch time metrics
CREATE TABLE IF NOT EXISTS avg_watch_time_metrics (
    id SERIAL PRIMARY KEY,
    metric_date DATE NOT NULL UNIQUE,
    avg_progress_seconds DOUBLE PRECISION NOT NULL,
    total_finished_views BIGINT NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Top movies metrics
CREATE TABLE IF NOT EXISTS top_movies_metrics (
    id SERIAL PRIMARY KEY,
    metric_date DATE NOT NULL,
    movie_id VARCHAR(100) NOT NULL,
    view_count BIGINT NOT NULL,
    rank INTEGER NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    UNIQUE(metric_date, movie_id)
);

-- Conversion metrics
CREATE TABLE IF NOT EXISTS conversion_metrics (
    id SERIAL PRIMARY KEY,
    metric_date DATE NOT NULL UNIQUE,
    started_count BIGINT NOT NULL,
    finished_count BIGINT NOT NULL,
    conversion_rate DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Retention metrics
CREATE TABLE IF NOT EXISTS retention_metrics (
    id SERIAL PRIMARY KEY,
    cohort_date DATE NOT NULL,
    day_number INTEGER NOT NULL,
    retained_users BIGINT NOT NULL,
    cohort_size BIGINT NOT NULL,
    retention_rate DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    UNIQUE(cohort_date, day_number)
);

-- Export history
CREATE TABLE IF NOT EXISTS export_history (
    id SERIAL PRIMARY KEY,
    export_date DATE NOT NULL UNIQUE,
    s3_path VARCHAR(500) NOT NULL,
    exported_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    status VARCHAR(50) DEFAULT 'completed'
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_aggregates_date ON aggregates(metric_date);
CREATE INDEX IF NOT EXISTS idx_dau_date ON dau_metrics(metric_date);
CREATE INDEX IF NOT EXISTS idx_top_movies_date ON top_movies_metrics(metric_date);
CREATE INDEX IF NOT EXISTS idx_retention_cohort ON retention_metrics(cohort_date, day_number);
