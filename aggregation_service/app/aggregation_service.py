import logging
import asyncio
from datetime import date, datetime, timedelta
from typing import Optional

from app.config import (
    ClickHouseConfig, PostgresConfig, S3Config, AggregationConfig,
    DAUMetric, AvgWatchTimeMetric, TopMovieMetric, ConversionMetric, RetentionMetric
)
from app.clickhouse_client import ClickHouseClient
from app.postgres_client import PostgresClient
from app.s3_exporter import S3Exporter

logger = logging.getLogger(__name__)


class AggregationService:
    """Service for computing and storing business metrics"""
    
    def __init__(
        self,
        ch_config: ClickHouseConfig,
        pg_config: PostgresConfig,
        s3_config: S3Config,
        agg_config: AggregationConfig
    ):
        self.ch_config = ch_config
        self.pg_config = pg_config
        self.s3_config = s3_config
        self.agg_config = agg_config
        
        self.ch_client: Optional[ClickHouseClient] = None
        self.pg_client: Optional[PostgresClient] = None
        self.s3_exporter: Optional[S3Exporter] = None
        
        self.running = False
    
    async def initialize(self):
        """Initialize all clients"""
        self.ch_client = ClickHouseClient(self.ch_config)
        self.ch_client.connect()
        
        self.pg_client = PostgresClient(self.pg_config)
        await self.pg_client.connect()
        
        self.s3_exporter = S3Exporter(self.s3_config)
        self.s3_exporter.connect()
        
        logger.info("Aggregation service initialized")
    
    async def close(self):
        """Close all clients"""
        if self.ch_client:
            self.ch_client.close()
        if self.pg_client:
            await self.pg_client.close()
        if self.s3_exporter:
            self.s3_exporter.close()
        
        logger.info("Aggregation service closed")
    
    async def run_aggregation(self, target_date: Optional[date] = None) -> dict:
        """
        Run full aggregation pipeline for a specific date.
        
        If target_date is None, uses yesterday's date.
        """
        if target_date is None:
            target_date = date.today() - timedelta(days=1)
        
        start_time = datetime.utcnow()
        logger.info(f"Starting aggregation for {target_date}")
        
        result = {
            'date': target_date.isoformat(),
            'started_at': start_time.isoformat(),
            'metrics': {}
        }
        
        try:
            # Check if there are events for this date
            events_count = self.ch_client.get_events_count(target_date)
            logger.info(f"Found {events_count} events for {target_date}")
            
            if events_count == 0:
                logger.warning(f"No events found for {target_date}, skipping aggregation")
                result['status'] = 'skipped'
                result['reason'] = 'no_events'
                return result
            
            # Calculate DAU
            dau = self.ch_client.get_dau(target_date)
            if dau:
                await self.pg_client.save_dau(dau)
                result['metrics']['dau'] = {
                    'unique_users': dau.unique_users
                }
            
            # Calculate average watch time
            avg_watch = self.ch_client.get_avg_watch_time(target_date)
            if avg_watch:
                await self.pg_client.save_avg_watch_time(avg_watch)
                result['metrics']['avg_watch_time'] = {
                    'avg_seconds': avg_watch.avg_progress_seconds,
                    'total_finished': avg_watch.total_finished_views
                }
            
            # Calculate top movies
            top_movies = self.ch_client.get_top_movies(target_date)
            if top_movies:
                await self.pg_client.save_top_movies(top_movies)
                result['metrics']['top_movies'] = [
                    {'movie_id': m.movie_id, 'views': m.view_count, 'rank': m.rank}
                    for m in top_movies
                ]
            
            # Calculate conversion
            conversion = self.ch_client.get_conversion(target_date)
            if conversion:
                await self.pg_client.save_conversion(conversion)
                result['metrics']['conversion'] = {
                    'rate': conversion.conversion_rate,
                    'started': conversion.started_count,
                    'finished': conversion.finished_count
                }
            
            # Calculate retention cohorts
            retention = self.ch_client.get_retention_cohorts(target_date)
            if retention:
                await self.pg_client.save_retention(retention)
                result['metrics']['retention'] = [
                    {
                        'cohort_date': r.cohort_date.isoformat(),
                        'day': r.day_number,
                        'rate': r.retention_rate
                    }
                    for r in retention
                ]
            
            # Export to S3
            aggregates = await self.pg_client.get_aggregates_for_date(target_date)
            s3_path = self.s3_exporter.export_aggregates(target_date, aggregates)
            await self.pg_client.save_export_record(target_date, s3_path)
            result['s3_path'] = s3_path
            
            end_time = datetime.utcnow()
            duration = (end_time - start_time).total_seconds()
            
            result['status'] = 'completed'
            result['completed_at'] = end_time.isoformat()
            result['duration_seconds'] = duration
            result['events_processed'] = events_count
            
            logger.info(f"Aggregation completed for {target_date} in {duration:.2f}s")
            
            return result
            
        except Exception as e:
            logger.error(f"Aggregation failed for {target_date}: {e}")
            result['status'] = 'failed'
            result['error'] = str(e)
            raise
    
    async def run_aggregation_range(self, start_date: date, end_date: date) -> list:
        """Run aggregation for a range of dates"""
        results = []
        current = start_date
        
        while current <= end_date:
            try:
                result = await self.run_aggregation(current)
                results.append(result)
            except Exception as e:
                logger.error(f"Failed to aggregate {current}: {e}")
                results.append({
                    'date': current.isoformat(),
                    'status': 'failed',
                    'error': str(e)
                })
            
            current += timedelta(days=1)
        
        return results
    
    async def run_loop(self):
        """Run aggregation loop on schedule"""
        self.running = True
        logger.info(f"Aggregation loop started with interval {self.agg_config.interval_seconds}s")
        
        while self.running:
            try:
                # Run aggregation for yesterday
                await self.run_aggregation()
            except Exception as e:
                logger.error(f"Aggregation loop error: {e}")
            
            await asyncio.sleep(self.agg_config.interval_seconds)
    
    def stop(self):
        """Stop the aggregation loop"""
        self.running = False
        logger.info("Aggregation loop stopped")
