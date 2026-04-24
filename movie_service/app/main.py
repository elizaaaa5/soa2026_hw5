import logging
import os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
import uvicorn

from app.models import MovieEvent, MovieEventCreate, EventResponse
from app.kafka_producer import KafkaProducer
from app.generator import EventGenerator

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://localhost:8081')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'movie-events')
GENERATOR_ENABLED = os.getenv('GENERATOR_ENABLED', 'false').lower() == 'true'
GENERATOR_INTERVAL = int(os.getenv('GENERATOR_INTERVAL', '5'))

# Global instances
producer: KafkaProducer = None
generator: EventGenerator = None
generator_task = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager"""
    global producer, generator, generator_task
    
    # Startup
    logger.info("Starting Movie Service...")
    
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        schema_registry_url=SCHEMA_REGISTRY_URL,
        topic=KAFKA_TOPIC
    )
    await producer.initialize()
    
    if GENERATOR_ENABLED:
        logger.info("Starting event generator...")
        generator = EventGenerator(producer, GENERATOR_INTERVAL)
        import asyncio
        generator_task = asyncio.create_task(generator.run())
    
    logger.info("Movie Service started successfully")
    
    yield
    
    # Shutdown
    logger.info("Shutting down Movie Service...")
    
    if generator:
        generator.stop()
    if generator_task:
        generator_task.cancel()
        try:
            await generator_task
        except asyncio.CancelledError:
            pass
    
    if producer:
        await producer.flush()
        producer.close()
    
    logger.info("Movie Service stopped")


app = FastAPI(
    title="Movie Service",
    description="Producer service for movie events",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "movie-service"}


@app.post("/events", response_model=EventResponse)
async def create_event(event_data: MovieEventCreate):
    """
    Create and publish a new movie event.
    
    Validates the event against the Avro schema and publishes to Kafka.
    """
    try:
        # Create full event with defaults
        event = MovieEvent(
            user_id=event_data.user_id,
            movie_id=event_data.movie_id,
            event_type=event_data.event_type,
            device_type=event_data.device_type,
            session_id=event_data.session_id,
            progress_seconds=event_data.progress_seconds,
            timestamp=event_data.timestamp or None
        )
        
        # Send to Kafka
        event_id = await producer.send_event(event)
        
        return EventResponse(
            event_id=event_id,
            status="published",
            message=f"Event {event.event_type.value} published successfully"
        )
        
    except ValueError as e:
        logger.warning(f"Validation error: {e}")
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to publish event: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to publish event: {str(e)}")


@app.post("/events/batch", response_model=list[EventResponse])
async def create_events(events_data: list[MovieEventCreate]):
    """
    Create and publish multiple events.
    
    Validates all events and publishes them to Kafka.
    """
    responses = []
    
    for event_data in events_data:
        try:
            event = MovieEvent(
                user_id=event_data.user_id,
                movie_id=event_data.movie_id,
                event_type=event_data.event_type,
                device_type=event_data.device_type,
                session_id=event_data.session_id,
                progress_seconds=event_data.progress_seconds,
                timestamp=event_data.timestamp or None
            )
            
            event_id = await producer.send_event(event)
            responses.append(EventResponse(
                event_id=event_id,
                status="published",
                message=f"Event {event.event_type.value} published successfully"
            ))
        except ValueError as e:
            responses.append(EventResponse(
                event_id="",
                status="error",
                message=str(e)
            ))
        except Exception as e:
            responses.append(EventResponse(
                event_id="",
                status="error",
                message=str(e)
            ))
    
    return responses


@app.get("/generator/status")
async def generator_status():
    """Get generator status"""
    if not GENERATOR_ENABLED:
        return {"enabled": False, "running": False}
    
    return {
        "enabled": True,
        "running": generator.running if generator else False,
        "interval_seconds": GENERATOR_INTERVAL
    }


@app.post("/generator/start")
async def start_generator():
    """Manually start the generator"""
    global generator_task
    
    if not GENERATOR_ENABLED:
        raise HTTPException(status_code=400, detail="Generator not enabled in configuration")
    
    if generator and generator.running:
        raise HTTPException(status_code=400, detail="Generator already running")
    
    import asyncio
    generator.running = True
    generator_task = asyncio.create_task(generator.run())
    
    return {"status": "started"}


@app.post("/generator/stop")
async def stop_generator():
    """Stop the generator"""
    if generator:
        generator.stop()
        return {"status": "stopped"}
    return {"status": "not_running"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
