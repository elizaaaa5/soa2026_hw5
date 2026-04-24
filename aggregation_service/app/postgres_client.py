import logging
from typing import List, Optional
from datetime import date, datetime
import asyncpg

from app.config import PostgresConfig, DAUMetric, AvgWatchTimeMetric, TopMovieMetric, ConversionMetric, RetentionMetric

logger = logging.getLogger(__name__)


class PostgresClient:
    """Client for storing aggregates in PostgreSQL"""
    
    def __init__(self, config: PostgresConfig):
        self.config = config
        self.pool = None
    
    async def connect(self):
        """Establish connection pool"""
        self.pool = await asyncpg.create_pool(
            host=self.config.host,
            port=self.config.port,
            database=self.config.database,
            user=self.config.user,
            password=self.config.password,
            min_size=2,
            max_size=10
        )
        logger.info(f"Connected to PostgreSQL at {self.config.host}:{self.config.port}")
    
    async def close(self):
        """Close connection pool"""
        if self.pool:
            await self.pool.close()
    
    async def save_dau(self, metric: DAUMetric):
        """Save DAU metric (upsert)"""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO dau_metrics (metric_date, unique_users, computed_at)
                VALUES ($1, $2, $3)
                ON CONFLICT (metric_date) 
                DO UPDATE SET unique_users = $2, computed_at = $3
            """, metric.date, metric.unique_users, metric.computed_at)
            logger.info(f"Saved DAU for {metric.date}: {metric.unique_users} users")
    
    async def save_avg_watch_time(self, metric: AvgWatchTimeMetric):
        """Save average watch time metric (upsert)"""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO avg_watch_time_metrics (metric_date, avg_progress_seconds, total_finished_views, computed_at)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (metric_date)
                DO UPDATE SET avg_progress_seconds = $2, total_finished_views = $3, computed_at = $4
            """, metric.date, metric.avg_progress_seconds, metric.total_finished_views, metric.computed_at)
            logger.info(f"Saved avg watch time for {metric.date}: {metric.avg_progress_seconds:.2f}s")
    
    async def save_top_movies(self, metrics: List[TopMovieMetric]):
        """Save top movies metrics (upsert)"""
        async with self.pool.acquire() as conn:
            # Delete existing entries for the date
            if metrics:
                await conn.execute(
                    "DELETE FROM top_movies_metrics WHERE metric_date = $1",
                    metrics[0].date
                )
            
            # Insert new entries
            for metric in metrics:
                await conn.execute("""
                    INSERT INTO top_movies_metrics (metric_date, movie_id, view_count, rank, computed_at)
                    VALUES ($1, $2, $3, $4, $5)
                """, metric.date, metric.movie_id, metric.view_count, metric.rank, metric.computed_at)
            
            logger.info(f"Saved {len(metrics)} top movies for {metrics[0].date if metrics else 'N/A'}")
    
    async def save_conversion(self, metric: ConversionMetric):
        """Save conversion metric (upsert)"""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO conversion_metrics (metric_date, started_count, finished_count, conversion_rate, computed_at)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (metric_date)
                DO UPDATE SET started_count = $2, finished_count = $3, conversion_rate = $4, computed_at = $5
            """, metric.date, metric.started_count, metric.finished_count, metric.conversion_rate, metric.computed_at)
            logger.info(f"Saved conversion for {metric.date}: {metric.conversion_rate:.2f}%")
    
    async def save_retention(self, metrics: List[RetentionMetric]):
        """Save retention metrics (upsert)"""
        async with self.pool.acquire() as conn:
            for metric in metrics:
                await conn.execute("""
                    INSERT INTO retention_metrics (cohort_date, day_number, retained_users, cohort_size, retention_rate, computed_at)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (cohort_date, day_number)
                    DO UPDATE SET retained_users = $3, cohort_size = $4, retention_rate = $5, computed_at = $6
                """, metric.cohort_date, metric.day_number, metric.retained_users, 
                    metric.cohort_size, metric.retention_rate, metric.computed_at)
            
            logger.info(f"Saved {len(metrics)} retention metrics")
    
    async def get_aggregates_for_date(self, target_date: date) -> dict:
        """Get all aggregates for a specific date"""
        async with self.pool.acquire() as conn:
            dau = await conn.fetchrow(
                "SELECT * FROM dau_metrics WHERE metric_date = $1",
                target_date
            )
            
            avg_watch = await conn.fetchrow(
                "SELECT * FROM avg_watch_time_metrics WHERE metric_date = $1",
                target_date
            )
            
            top_movies = await conn.fetch(
                "SELECT * FROM top_movies_metrics WHERE metric_date = $1 ORDER BY rank",
                target_date
            )
            
            conversion = await conn.fetchrow(
                "SELECT * FROM conversion_metrics WHERE metric_date = $1",
                target_date
            )
            
            retention = await conn.fetch(
                "SELECT * FROM retention_metrics WHERE cohort_date = $1 ORDER BY day_number",
                target_date
            )
            
            return {
                'date': target_date.isoformat(),
                'dau': dict(dau) if dau else None,
                'avg_watch_time': dict(avg_watch) if avg_watch else None,
                'top_movies': [dict(m) for m in top_movies],
                'conversion': dict(conversion) if conversion else None,
                'retention': [dict(r) for r in retention]
            }
    
    async def save_export_record(self, export_date: date, s3_path: str):
        """Save export record"""
        async with self.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO export_history (export_date, s3_path, status)
                VALUES ($1, $2, 'completed')
                ON CONFLICT (export_date)
                DO UPDATE SET s3_path = $2, exported_at = now(), status = 'completed'
            """, export_date, s3_path)
            logger.info(f"Saved export record for {export_date}: {s3_path}")
