import logging
from typing import List, Optional
from datetime import date, datetime, timedelta
import clickhouse_connect

from app.config import ClickHouseConfig, DAUMetric, AvgWatchTimeMetric, TopMovieMetric, ConversionMetric, RetentionMetric

logger = logging.getLogger(__name__)


class ClickHouseClient:
    """Client for querying ClickHouse"""
    
    def __init__(self, config: ClickHouseConfig):
        self.config = config
        self.client = None
    
    def connect(self):
        """Establish connection to ClickHouse"""
        self.client = clickhouse_connect.get_client(
            host=self.config.host,
            port=self.config.port,
            database=self.config.database,
            username=self.config.user,
            password=self.config.password
        )
        logger.info(f"Connected to ClickHouse at {self.config.host}:{self.config.port}")
    
    def close(self):
        """Close connection"""
        if self.client:
            self.client.close()
    
    def get_dau(self, target_date: date) -> Optional[DAUMetric]:
        """Calculate DAU for a specific date"""
        query = """
        SELECT 
            toDate(timestamp) as date,
            uniqExact(user_id) as unique_users
        FROM movie_events
        WHERE toDate(timestamp) = %(date)s
        GROUP BY date
        """
        
        result = self.client.query(query, parameters={'date': target_date.isoformat()})
        
        if result.result_rows:
            row = result.result_rows[0]
            return DAUMetric(
                date=row[0],
                unique_users=row[1],
                computed_at=datetime.utcnow()
            )
        return None
    
    def get_avg_watch_time(self, target_date: date) -> Optional[AvgWatchTimeMetric]:
        """Calculate average watch time for finished views"""
        query = """
        SELECT 
            toDate(timestamp) as date,
            avg(progress_seconds) as avg_progress,
            count() as total_finished
        FROM movie_events
        WHERE toDate(timestamp) = %(date)s
          AND event_type = 'VIEW_FINISHED'
          AND progress_seconds IS NOT NULL
        GROUP BY date
        """
        
        result = self.client.query(query, parameters={'date': target_date.isoformat()})
        
        if result.result_rows:
            row = result.result_rows[0]
            return AvgWatchTimeMetric(
                date=row[0],
                avg_progress_seconds=float(row[1]) if row[1] else 0.0,
                total_finished_views=row[2],
                computed_at=datetime.utcnow()
            )
        return AvgWatchTimeMetric(
            date=target_date,
            avg_progress_seconds=0.0,
            total_finished_views=0,
            computed_at=datetime.utcnow()
        )
    
    def get_top_movies(self, target_date: date, limit: int = 10) -> List[TopMovieMetric]:
        """Get top movies by view count"""
        query = """
        SELECT 
            toDate(timestamp) as date,
            movie_id,
            count() as view_count,
            row_number() OVER (ORDER BY count() DESC) as rank
        FROM movie_events
        WHERE toDate(timestamp) = %(date)s
          AND event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
        GROUP BY date, movie_id
        ORDER BY view_count DESC
        LIMIT %(limit)s
        """
        
        result = self.client.query(query, parameters={
            'date': target_date.isoformat(),
            'limit': limit
        })
        
        metrics = []
        for row in result.result_rows:
            metrics.append(TopMovieMetric(
                date=row[0],
                movie_id=row[1],
                view_count=row[2],
                rank=int(row[3]),
                computed_at=datetime.utcnow()
            ))
        
        return metrics
    
    def get_conversion(self, target_date: date) -> Optional[ConversionMetric]:
        """Calculate conversion rate (VIEW_FINISHED / VIEW_STARTED)"""
        query = """
        SELECT 
            toDate(timestamp) as date,
            countIf(event_type = 'VIEW_STARTED') as started,
            countIf(event_type = 'VIEW_FINISHED') as finished
        FROM movie_events
        WHERE toDate(timestamp) = %(date)s
          AND event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
        GROUP BY date
        """
        
        result = self.client.query(query, parameters={'date': target_date.isoformat()})
        
        if result.result_rows:
            row = result.result_rows[0]
            started = row[1]
            finished = row[2]
            conversion_rate = (finished / started * 100) if started > 0 else 0.0
            
            return ConversionMetric(
                date=row[0],
                started_count=started,
                finished_count=finished,
                conversion_rate=conversion_rate,
                computed_at=datetime.utcnow()
            )
        return ConversionMetric(
            date=target_date,
            started_count=0,
            finished_count=0,
            conversion_rate=0.0,
            computed_at=datetime.utcnow()
        )
    
    def get_retention_cohorts(self, target_date: date, days_back: int = 30) -> List[RetentionMetric]:
        """
        Calculate retention cohorts.
        Returns retention for each cohort up to Day 7.
        """
        # First, ensure user_first_activity table is populated
        self._update_user_first_activity(target_date, days_back)
        
        # Then calculate retention
        query = """
        WITH 
            user_first_dates AS (
                SELECT user_id, first_activity_date
                FROM user_first_activity
                WHERE first_activity_date >= %(start_date)s
                  AND first_activity_date <= %(end_date)s
            ),
            user_activity AS (
                SELECT DISTINCT user_id, toDate(timestamp) as activity_date
                FROM movie_events
                WHERE toDate(timestamp) >= %(start_date)s
                  AND toDate(timestamp) <= %(end_date)s + INTERVAL 7 DAY
            ),
            cohort_sizes AS (
                SELECT first_activity_date as cohort_date, count(DISTINCT user_id) as size
                FROM user_first_dates
                GROUP BY first_activity_date
            ),
            retention AS (
                SELECT 
                    ufd.first_activity_date as cohort_date,
                    datediff('day', ufd.first_activity_date, ua.activity_date) as day_number,
                    count(DISTINCT ufd.user_id) as retained_users
                FROM user_first_dates ufd
                JOIN user_activity ua ON ufd.user_id = ua.user_id
                WHERE datediff('day', ufd.first_activity_date, ua.activity_date) BETWEEN 0 AND 7
                GROUP BY ufd.first_activity_date, day_number
            )
        SELECT 
            r.cohort_date,
            r.day_number,
            r.retained_users,
            cs.size as cohort_size,
            round(r.retained_users * 100.0 / cs.size, 2) as retention_rate
        FROM retention r
        JOIN cohort_sizes cs ON r.cohort_date = cs.cohort_date
        ORDER BY r.cohort_date, r.day_number
        """
        
        start_date = target_date - timedelta(days=days_back)
        result = self.client.query(query, parameters={
            'start_date': start_date.isoformat(),
            'end_date': target_date.isoformat()
        })
        
        metrics = []
        for row in result.result_rows:
            metrics.append(RetentionMetric(
                cohort_date=row[0],
                day_number=row[1],
                retained_users=row[2],
                cohort_size=row[3],
                retention_rate=float(row[4]) if row[4] else 0.0,
                computed_at=datetime.utcnow()
            ))
        
        return metrics
    
    def _update_user_first_activity(self, target_date: date, days_back: int):
        """Update user first activity table"""
        query = """
        INSERT INTO user_first_activity (user_id, first_activity_date, computed_at)
        SELECT 
            user_id,
            min(toDate(timestamp)) as first_activity_date,
            now() as computed_at
        FROM movie_events
        WHERE toDate(timestamp) >= %(start_date)s
          AND toDate(timestamp) <= %(end_date)s
        GROUP BY user_id
        """
        
        start_date = target_date - timedelta(days=days_back)
        self.client.query(query, parameters={
            'start_date': start_date.isoformat(),
            'end_date': target_date.isoformat()
        })
    
    def get_events_count(self, target_date: date) -> int:
        """Get total events count for a date"""
        query = """
        SELECT count() FROM movie_events
        WHERE toDate(timestamp) = %(date)s
        """
        result = self.client.query(query, parameters={'date': target_date.isoformat()})
        return result.result_rows[0][0] if result.result_rows else 0
