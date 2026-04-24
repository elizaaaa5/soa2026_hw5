import asyncio
import random
import uuid
import logging
from datetime import datetime, timedelta
from typing import List, Dict
from enum import Enum

from app.models import MovieEvent, EventType, DeviceType
from app.kafka_producer import KafkaProducer

logger = logging.getLogger(__name__)


class EventGenerator:
    """Generates realistic synthetic movie events"""
    
    # Sample data
    MOVIE_IDS = [
        "movie_001", "movie_002", "movie_003", "movie_004", "movie_005",
        "movie_006", "movie_007", "movie_008", "movie_009", "movie_010"
    ]
    
    USER_POOL_SIZE = 100
    DEVICE_WEIGHTS = {
        DeviceType.MOBILE: 0.4,
        DeviceType.DESKTOP: 0.35,
        DeviceType.TV: 0.15,
        DeviceType.TABLET: 0.1
    }
    
    # Movie durations in seconds (30 min to 2.5 hours)
    MOVIE_DURATIONS = {f"movie_{i:03d}": random.randint(1800, 9000) for i in range(1, 11)}
    
    def __init__(self, producer: KafkaProducer, interval_seconds: int = 5):
        self.producer = producer
        self.interval_seconds = interval_seconds
        self.running = False
        
        # Track active sessions
        self.active_sessions: Dict[str, Dict] = {}
        # Track user behavior patterns
        self.user_return_probability = 0.3  # Probability of returning user
        
    def _generate_user_id(self) -> str:
        """Generate user ID with some returning users"""
        if random.random() < self.user_return_probability and self.active_sessions:
            # Return an existing user
            existing_user = random.choice(list(self.active_sessions.keys()))
            return existing_user.split("_")[0]  # Extract user_id from session key
        return f"user_{random.randint(1, self.USER_POOL_SIZE):03d}"
    
    def _select_device(self) -> DeviceType:
        """Select device type based on weights"""
        devices = list(self.DEVICE_WEIGHTS.keys())
        weights = list(self.DEVICE_WEIGHTS.values())
        return random.choices(devices, weights=weights)[0]
    
    def _generate_session_id(self, user_id: str) -> str:
        """Generate unique session ID"""
        return f"{user_id}_session_{uuid.uuid4().hex[:8]}"
    
    async def _generate_view_sequence(self, user_id: str, movie_id: str) -> List[MovieEvent]:
        """Generate a realistic viewing sequence"""
        events = []
        session_id = self._generate_session_id(user_id)
        device = self._select_device()
        movie_duration = self.MOVIE_DURATIONS.get(movie_id, 5400)
        
        base_time = datetime.utcnow()
        current_progress = 0
        
        # VIEW_STARTED
        events.append(MovieEvent(
            user_id=user_id,
            movie_id=movie_id,
            event_type=EventType.VIEW_STARTED,
            device_type=device,
            session_id=session_id,
            progress_seconds=0,
            timestamp=base_time
        ))
        
        # Simulate viewing behavior
        while current_progress < movie_duration:
            # Random watch duration before next action (30s to 5min)
            watch_duration = random.randint(30, 300)
            current_progress = min(current_progress + watch_duration, movie_duration)
            
            time_offset = timedelta(seconds=watch_duration)
            
            # Decide next action
            if current_progress >= movie_duration * 0.95:
                # Likely to finish
                if random.random() < 0.8:
                    events.append(MovieEvent(
                        user_id=user_id,
                        movie_id=movie_id,
                        event_type=EventType.VIEW_FINISHED,
                        device_type=device,
                        session_id=session_id,
                        progress_seconds=current_progress,
                        timestamp=base_time + time_offset
                    ))
                    break
            
            # Random action: pause, resume, or abandon
            action = random.choices(
                ['pause', 'abandon', 'continue'],
                weights=[0.3, 0.2, 0.5]
            )[0]
            
            if action == 'pause':
                events.append(MovieEvent(
                    user_id=user_id,
                    movie_id=movie_id,
                    event_type=EventType.VIEW_PAUSED,
                    device_type=device,
                    session_id=session_id,
                    progress_seconds=current_progress,
                    timestamp=base_time + time_offset
                ))
                
                # Resume after pause (10s to 5min)
                resume_delay = random.randint(10, 300)
                events.append(MovieEvent(
                    user_id=user_id,
                    movie_id=movie_id,
                    event_type=EventType.VIEW_RESUMED,
                    device_type=device,
                    session_id=session_id,
                    progress_seconds=current_progress,
                    timestamp=base_time + time_offset + timedelta(seconds=resume_delay)
                ))
                base_time = base_time + time_offset + timedelta(seconds=resume_delay)
                
            elif action == 'abandon':
                break
            
            else:  # continue watching
                base_time = base_time + time_offset
        
        # Maybe like the movie (30% chance if finished)
        if events[-1].event_type == EventType.VIEW_FINISHED and random.random() < 0.3:
            events.append(MovieEvent(
                user_id=user_id,
                movie_id=movie_id,
                event_type=EventType.LIKED,
                device_type=device,
                session_id=session_id,
                progress_seconds=None,
                timestamp=events[-1].timestamp + timedelta(seconds=random.randint(1, 10))
            ))
        
        return events
    
    async def _generate_search_event(self, user_id: str) -> MovieEvent:
        """Generate a search event"""
        return MovieEvent(
            user_id=user_id,
            movie_id=random.choice(self.MOVIE_IDS),
            event_type=EventType.SEARCHED,
            device_type=self._select_device(),
            session_id=self._generate_session_id(user_id),
            progress_seconds=None
        )
    
    async def generate_batch(self) -> List[MovieEvent]:
        """Generate a batch of events"""
        events = []
        
        # Generate 1-5 view sequences
        num_views = random.randint(1, 5)
        for _ in range(num_views):
            user_id = self._generate_user_id()
            movie_id = random.choice(self.MOVIE_IDS)
            view_events = await self._generate_view_sequence(user_id, movie_id)
            events.extend(view_events)
        
        # Generate 0-3 search events
        num_searches = random.randint(0, 3)
        for _ in range(num_searches):
            user_id = self._generate_user_id()
            events.append(await self._generate_search_event(user_id))
        
        # Sort by timestamp
        events.sort(key=lambda e: e.timestamp)
        
        return events
    
    async def run(self):
        """Run the generator loop"""
        self.running = True
        logger.info(f"Event generator started with interval {self.interval_seconds}s")
        
        while self.running:
            try:
                events = await self.generate_batch()
                
                for event in events:
                    try:
                        await self.producer.send_event(event)
                    except Exception as e:
                        logger.error(f"Failed to send event: {e}")
                
                logger.info(f"Generated and sent {len(events)} events")
                
            except Exception as e:
                logger.error(f"Generator error: {e}")
            
            await asyncio.sleep(self.interval_seconds)
    
    def stop(self):
        """Stop the generator"""
        self.running = False
        logger.info("Event generator stopped")
