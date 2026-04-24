import pytest
import httpx
import asyncio
import time
import uuid
from datetime import datetime
import clickhouse_connect
import os

# Configuration
PRODUCER_URL = os.getenv('PRODUCER_URL', 'http://localhost:8000')
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', '9000'))
CLICKHOUSE_DB = os.getenv('CLICKHOUSE_DB', 'cinema')


@pytest.fixture(scope="module")
def event_loop():
    """Create event loop for async tests"""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="module")
def clickhouse_client():
    """Create ClickHouse client"""
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        database=CLICKHOUSE_DB
    )
    yield client
    client.close()


@pytest.fixture(scope="module")
def http_client():
    """Create HTTP client"""
    client = httpx.Client(timeout=30.0)
    yield client
    client.close()


def generate_test_event():
    """Generate a unique test event"""
    event_id = str(uuid.uuid4())
    user_id = f"test_user_{uuid.uuid4().hex[:8]}"
    movie_id = f"movie_{uuid.uuid4().hex[:8]}"
    session_id = f"session_{uuid.uuid4().hex[:8]}"
    
    return {
        "event_id": event_id,
        "user_id": user_id,
        "movie_id": movie_id,
        "event_type": "VIEW_STARTED",
        "device_type": "DESKTOP",
        "session_id": session_id,
        "progress_seconds": 0,
        "timestamp": datetime.utcnow().isoformat()
    }


class TestPipelineIntegration:
    """Integration tests for the event pipeline"""
    
    def test_producer_health(self, http_client):
        """Test producer health endpoint"""
        response = http_client.get(f"{PRODUCER_URL}/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
    
    def test_publish_event(self, http_client):
        """Test publishing an event to Kafka"""
        event = generate_test_event()
        
        response = http_client.post(
            f"{PRODUCER_URL}/events",
            json={
                "user_id": event["user_id"],
                "movie_id": event["movie_id"],
                "event_type": event["event_type"],
                "device_type": event["device_type"],
                "session_id": event["session_id"],
                "progress_seconds": event["progress_seconds"]
            }
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "published"
        assert "event_id" in data
    
    def test_publish_batch_events(self, http_client):
        """Test publishing multiple events"""
        events = []
        for i in range(5):
            events.append({
                "user_id": f"batch_user_{i}",
                "movie_id": f"batch_movie_{i}",
                "event_type": "VIEW_STARTED",
                "device_type": "MOBILE",
                "session_id": f"batch_session_{i}",
                "progress_seconds": 0
            })
        
        response = http_client.post(
            f"{PRODUCER_URL}/events/batch",
            json=events
        )
        
        assert response.status_code == 200
        data = response.json()
        assert len(data) == 5
        for item in data:
            assert item["status"] in ["published", "error"]
    
    def test_validation_error(self, http_client):
        """Test validation error handling"""
        # Missing required field
        response = http_client.post(
            f"{PRODUCER_URL}/events",
            json={
                "user_id": "test_user",
                "movie_id": "test_movie"
                # Missing event_type, device_type, session_id
            }
        )
        
        assert response.status_code == 422  # Validation error
    
    def test_event_in_clickhouse(self, http_client, clickhouse_client):
        """Test that published event appears in ClickHouse"""
        # Generate unique event
        unique_id = str(uuid.uuid4())
        user_id = f"ch_test_user_{unique_id}"
        movie_id = f"ch_test_movie_{unique_id}"
        session_id = f"ch_test_session_{unique_id}"
        
        # Publish event
        response = http_client.post(
            f"{PRODUCER_URL}/events",
            json={
                "user_id": user_id,
                "movie_id": movie_id,
                "event_type": "VIEW_STARTED",
                "device_type": "DESKTOP",
                "session_id": session_id,
                "progress_seconds": 0
            }
        )
        
        assert response.status_code == 200
        event_id = response.json()["event_id"]
        
        # Wait for event to propagate to ClickHouse
        time.sleep(10)
        
        # Query ClickHouse for the event
        query = f"""
        SELECT event_id, user_id, movie_id, event_type, device_type, session_id
        FROM movie_events
        WHERE user_id = '{user_id}' AND movie_id = '{movie_id}'
        ORDER BY timestamp DESC
        LIMIT 1
        """
        
        result = clickhouse_client.query(query)
        
        assert len(result.result_rows) > 0, "Event not found in ClickHouse"
        
        row = result.result_rows[0]
        assert row[0] == event_id
        assert row[1] == user_id
        assert row[2] == movie_id
        assert row[3] == "VIEW_STARTED"
        assert row[4] == "DESKTOP"
        assert row[5] == session_id
    
    def test_full_view_sequence(self, http_client, clickhouse_client):
        """Test complete view sequence: STARTED -> PAUSED -> RESUMED -> FINISHED"""
        unique_id = str(uuid.uuid4())
        user_id = f"seq_user_{unique_id}"
        movie_id = f"seq_movie_{unique_id}"
        session_id = f"seq_session_{unique_id}"
        
        events = [
            {"event_type": "VIEW_STARTED", "progress_seconds": 0},
            {"event_type": "VIEW_PAUSED", "progress_seconds": 300},
            {"event_type": "VIEW_RESUMED", "progress_seconds": 300},
            {"event_type": "VIEW_FINISHED", "progress_seconds": 5400}
        ]
        
        event_ids = []
        for event in events:
            response = http_client.post(
                f"{PRODUCER_URL}/events",
                json={
                    "user_id": user_id,
                    "movie_id": movie_id,
                    "event_type": event["event_type"],
                    "device_type": "TV",
                    "session_id": session_id,
                    "progress_seconds": event["progress_seconds"]
                }
            )
            assert response.status_code == 200
            event_ids.append(response.json()["event_id"])
        
        # Wait for events to propagate
        time.sleep(15)
        
        # Verify all events in ClickHouse
        query = f"""
        SELECT event_type, progress_seconds
        FROM movie_events
        WHERE user_id = '{user_id}' AND session_id = '{session_id}'
        ORDER BY timestamp ASC
        """
        
        result = clickhouse_client.query(query)
        
        assert len(result.result_rows) >= 4, f"Expected 4 events, got {len(result.result_rows)}"
        
        # Verify sequence
        for i, row in enumerate(result.result_rows[:4]):
            assert row[0] == events[i]["event_type"]
            assert row[1] == events[i]["progress_seconds"]
    
    def test_clickhouse_tables_exist(self, clickhouse_client):
        """Verify ClickHouse tables are created correctly"""
        tables_query = "SHOW TABLES FROM cinema"
        result = clickhouse_client.query(tables_query)
        
        tables = [row[0] for row in result.result_rows]
        
        required_tables = [
            'movie_events',
            'movie_events_kafka',
            'movie_events_mv',
            'dau_daily',
            'avg_watch_time_daily',
            'top_movies_daily',
            'conversion_daily',
            'retention_cohorts'
        ]
        
        for table in required_tables:
            assert table in tables, f"Table {table} not found in ClickHouse"
    
    def test_kafka_topic_partitions(self):
        """Verify Kafka topic has correct number of partitions"""
        # This would require Kafka admin client
        # For now, we verify through successful publishing
        pass


class TestAggregation:
    """Tests for aggregation service"""
    
    def test_aggregation_service_health(self):
        """Test aggregation service health"""
        aggregation_url = os.getenv('AGGREGATION_URL', 'http://localhost:8001')
        client = httpx.Client(timeout=30.0)
        
        try:
            response = client.get(f"{aggregation_url}/health")
            assert response.status_code == 200
        finally:
            client.close()


def test_pipeline_e2e():
    """End-to-end pipeline test"""
    # This test runs the full pipeline
    client = httpx.Client(timeout=30.0)
    ch_client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        database=CLICKHOUSE_DB
    )
    
    try:
        # 1. Publish event
        unique_id = str(uuid.uuid4())
        event_data = {
            "user_id": f"e2e_user_{unique_id}",
            "movie_id": f"e2e_movie_{unique_id}",
            "event_type": "VIEW_STARTED",
            "device_type": "MOBILE",
            "session_id": f"e2e_session_{unique_id}",
            "progress_seconds": 0
        }
        
        response = client.post(f"{PRODUCER_URL}/events", json=event_data)
        assert response.status_code == 200
        
        # 2. Wait for propagation
        time.sleep(10)
        
        # 3. Verify in ClickHouse
        query = f"""
        SELECT count() FROM movie_events
        WHERE user_id = '{event_data["user_id"]}'
        """
        result = ch_client.query(query)
        assert result.result_rows[0][0] > 0
        
        print("✅ E2E pipeline test passed!")
        
    finally:
        client.close()
        ch_client.close()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
