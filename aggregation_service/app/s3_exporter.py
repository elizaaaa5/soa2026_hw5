import logging
import json
from datetime import date, datetime
from typing import Dict, Any, Optional
from minio import Minio
from minio.error import S3Error
import io

from app.config import S3Config

logger = logging.getLogger(__name__)


class S3Exporter:
    """Export aggregates to S3-compatible storage"""
    
    def __init__(self, config: S3Config):
        self.config = config
        self.client = None
    
    def connect(self):
        """Initialize S3 client"""
        self.client = Minio(
            self.config.endpoint.replace('http://', '').replace('https://', ''),
            access_key=self.config.access_key,
            secret_key=self.config.secret_key,
            secure=self.config.secure
        )
        
        # Ensure bucket exists
        try:
            if not self.client.bucket_exists(self.config.bucket):
                self.client.make_bucket(self.config.bucket)
                logger.info(f"Created bucket: {self.config.bucket}")
        except S3Error as e:
            logger.error(f"Failed to create bucket: {e}")
        
        logger.info(f"Connected to S3 at {self.config.endpoint}")
    
    def close(self):
        """Close S3 client"""
        pass
    
    def export_aggregates(self, target_date: date, aggregates: Dict[str, Any]) -> str:
        """
        Export aggregates to S3.
        
        Path format: s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json
        """
        # Prepare data
        export_data = {
            'export_date': target_date.isoformat(),
            'exported_at': datetime.utcnow().isoformat(),
            'metrics': aggregates
        }
        
        # Create JSON content
        content = json.dumps(export_data, indent=2, default=str)
        content_bytes = content.encode('utf-8')
        
        # Build S3 path
        object_name = f"daily/{target_date.isoformat()}/aggregates.json"
        
        try:
            # Upload to S3
            self.client.put_object(
                self.config.bucket,
                object_name,
                data=io.BytesIO(content_bytes),
                length=len(content_bytes),
                content_type='application/json'
            )
            
            s3_path = f"s3://{self.config.bucket}/{object_name}"
            logger.info(f"Exported aggregates to {s3_path}")
            
            return s3_path
            
        except S3Error as e:
            logger.error(f"Failed to export to S3: {e}")
            raise
    
    def export_aggregates_csv(self, target_date: date, aggregates: Dict[str, Any]) -> str:
        """
        Export aggregates to S3 in CSV format.
        
        Path format: s3://movie-analytics/daily/YYYY-MM-DD/aggregates.csv
        """
        import csv
        
        # Prepare CSV content
        output = io.StringIO()
        writer = csv.writer(output)
        
        # Write header
        writer.writerow(['metric_name', 'metric_value', 'date'])
        
        # Write DAU
        if aggregates.get('dau'):
            writer.writerow(['dau', aggregates['dau']['unique_users'], target_date])
        
        # Write avg watch time
        if aggregates.get('avg_watch_time'):
            writer.writerow(['avg_watch_time_seconds', aggregates['avg_watch_time']['avg_progress_seconds'], target_date])
            writer.writerow(['total_finished_views', aggregates['avg_watch_time']['total_finished_views'], target_date])
        
        # Write conversion
        if aggregates.get('conversion'):
            writer.writerow(['conversion_rate', aggregates['conversion']['conversion_rate'], target_date])
            writer.writerow(['views_started', aggregates['conversion']['started_count'], target_date])
            writer.writerow(['views_finished', aggregates['conversion']['finished_count'], target_date])
        
        # Write top movies
        for movie in aggregates.get('top_movies', []):
            writer.writerow([f'top_movie_{movie["rank"]}_views', movie['view_count'], target_date])
            writer.writerow([f'top_movie_{movie["rank"]}_id', movie['movie_id'], target_date])
        
        # Write retention
        for ret in aggregates.get('retention', []):
            writer.writerow([f'retention_day_{ret["day_number"]}', ret['retention_rate'], ret['cohort_date']])
        
        content = output.getvalue()
        content_bytes = content.encode('utf-8')
        
        # Build S3 path
        object_name = f"daily/{target_date.isoformat()}/aggregates.csv"
        
        try:
            self.client.put_object(
                self.config.bucket,
                object_name,
                data=io.BytesIO(content_bytes),
                length=len(content_bytes),
                content_type='text/csv'
            )
            
            s3_path = f"s3://{self.config.bucket}/{object_name}"
            logger.info(f"Exported aggregates (CSV) to {s3_path}")
            
            return s3_path
            
        except S3Error as e:
            logger.error(f"Failed to export to S3: {e}")
            raise
    
    def check_export_exists(self, target_date: date) -> bool:
        """Check if export already exists for a date"""
        object_name = f"daily/{target_date.isoformat()}/aggregates.json"
        
        try:
            self.client.stat_object(self.config.bucket, object_name)
            return True
        except S3Error:
            return False
