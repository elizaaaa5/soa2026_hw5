import os
from dataclasses import dataclass
from datetime import date, datetime
from typing import Optional, Dict, Any, List


@dataclass
class ClickHouseConfig:
    host: str = os.getenv('CLICKHOUSE_HOST', 'localhost')
    port: int = int(os.getenv('CLICKHOUSE_PORT', '9000'))
    database: str = os.getenv('CLICKHOUSE_DB', 'cinema')
    user: str = os.getenv('CLICKHOUSE_USER', 'default')
    password: str = os.getenv('CLICKHOUSE_PASSWORD', '')


@dataclass
class PostgresConfig:
    host: str = os.getenv('POSTGRES_HOST', 'localhost')
    port: int = int(os.getenv('POSTGRES_PORT', '5432'))
    database: str = os.getenv('POSTGRES_DB', 'cinema_analytics')
    user: str = os.getenv('POSTGRES_USER', 'analytics')
    password: str = os.getenv('POSTGRES_PASSWORD', 'analytics123')


@dataclass
class S3Config:
    endpoint: str = os.getenv('S3_ENDPOINT', 'http://localhost:9000')
    access_key: str = os.getenv('S3_ACCESS_KEY', 'minioadmin')
    secret_key: str = os.getenv('S3_SECRET_KEY', 'minioadmin')
    bucket: str = os.getenv('S3_BUCKET', 'movie-analytics')
    secure: bool = os.getenv('S3_SECURE', 'false').lower() == 'true'


@dataclass
class AggregationConfig:
    interval_seconds: int = int(os.getenv('AGGREGATION_INTERVAL', '60'))


@dataclass
class DAUMetric:
    date: date
    unique_users: int
    computed_at: datetime


@dataclass
class AvgWatchTimeMetric:
    date: date
    avg_progress_seconds: float
    total_finished_views: int
    computed_at: datetime


@dataclass
class TopMovieMetric:
    date: date
    movie_id: str
    view_count: int
    rank: int
    computed_at: datetime


@dataclass
class ConversionMetric:
    date: date
    started_count: int
    finished_count: int
    conversion_rate: float
    computed_at: datetime


@dataclass
class RetentionMetric:
    cohort_date: date
    day_number: int
    retained_users: int
    cohort_size: int
    retention_rate: float
    computed_at: datetime


@dataclass
class AggregationResult:
    date: date
    dau: Optional[DAUMetric] = None
    avg_watch_time: Optional[AvgWatchTimeMetric] = None
    top_movies: List[TopMovieMetric] = None
    conversion: Optional[ConversionMetric] = None
    retention: List[RetentionMetric] = None
    
    def __post_init__(self):
        if self.top_movies is None:
            self.top_movies = []
        if self.retention is None:
            self.retention = []
