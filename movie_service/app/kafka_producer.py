import json
import logging
from typing import Optional
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException
import httpx
from fastavro.schema import load_schema, parse_schema
from fastavro.validation import validate

from app.models import MovieEvent

logger = logging.getLogger(__name__)


class KafkaProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        schema_registry_url: str,
        topic: str,
        num_partitions: int = 3,
        replication_factor: int = 2
    ):
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url
        self.topic = topic
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        
        self.producer_config = {
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
            'retries': 5,
            'retry.backoff.ms': 100,
            'retry.backoff.max.ms': 10000,
            'enable.idempotence': True,
            'linger.ms': 10,
            'batch.size': 16384,
            'compression.type': 'snappy'
        }
        
        self.producer: Optional[Producer] = None
        self.schema_id: Optional[int] = None
        self.schema = None

    async def initialize(self):
        """Initialize producer and register schema"""
        self.producer = Producer(self.producer_config)
        await self._register_schema()
        logger.info(f"Kafka producer initialized for topic {self.topic}")

    async def _register_schema(self):
        """Register Avro schema with Schema Registry"""
        schema_str = json.dumps({
            "type": "record",
            "name": "MovieEvent",
            "namespace": "com.cinema.events",
            "fields": [
                {"name": "event_id", "type": "string"},
                {"name": "user_id", "type": "string"},
                {"name": "movie_id", "type": "string"},
                {"name": "event_type", "type": {
                    "type": "enum",
                    "name": "EventType",
                    "symbols": ["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
                }},
                {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"},
                {"name": "device_type", "type": {
                    "type": "enum",
                    "name": "DeviceType",
                    "symbols": ["MOBILE", "DESKTOP", "TV", "TABLET"]
                }},
                {"name": "session_id", "type": "string"},
                {"name": "progress_seconds", "type": ["null", "int"], "default": None}
            ]
        })

        async with httpx.AsyncClient() as client:
            # Check if schema already exists
            response = await client.post(
                f"{self.schema_registry_url}/subjects/{self.topic}-value/versions",
                headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
                json={"schema": schema_str}
            )
            
            if response.status_code in [200, 201]:
                self.schema_id = response.json()['id']
                logger.info(f"Schema registered with ID: {self.schema_id}")
            else:
                # Schema might already exist, get latest version
                response = await client.get(
                    f"{self.schema_registry_url}/subjects/{self.topic}-value/versions/latest"
                )
                if response.status_code == 200:
                    self.schema_id = response.json()['id']
                    logger.info(f"Using existing schema with ID: {self.schema_id}")
                else:
                    raise Exception(f"Failed to register schema: {response.text}")

        # Parse schema for validation
        self.schema = parse_schema(json.loads(schema_str))

    def _delivery_callback(self, err, msg):
        """Callback for message delivery reports"""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

    async def send_event(self, event: MovieEvent) -> str:
        """Send event to Kafka topic"""
        if not self.producer:
            raise RuntimeError("Producer not initialized")

        # Validate event against schema
        event_dict = event.to_avro_dict()
        try:
            validate(event_dict, self.schema)
        except Exception as e:
            logger.error(f"Schema validation failed: {e}")
            raise ValueError(f"Event does not match schema: {e}")

        # Use user_id as partition key to maintain order for same user
        partition_key = event.user_id.encode('utf-8')
        
        # Create message with schema ID header (Confluent format)
        import struct
        header = struct.pack('>bI', 0, self.schema_id)
        message_value = header + json.dumps(event_dict).encode('utf-8')

        try:
            self.producer.produce(
                topic=self.topic,
                key=partition_key,
                value=message_value,
                callback=self._delivery_callback
            )
            self.producer.poll(0)  # Trigger delivery callbacks
            
            logger.info(f"Published event {event.event_id} ({event.event_type.value}) for user {event.user_id}")
            return event.event_id
            
        except KafkaException as e:
            logger.error(f"Failed to publish event: {e}")
            raise

    async def flush(self):
        """Flush pending messages"""
        if self.producer:
            self.producer.flush()

    def close(self):
        """Close producer"""
        if self.producer:
            self.producer.flush()
            logger.info("Kafka producer closed")
