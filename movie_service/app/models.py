from pydantic import BaseModel, Field, field_validator
from enum import Enum
from typing import Optional
from datetime import datetime
import uuid


class EventType(str, Enum):
    VIEW_STARTED = "VIEW_STARTED"
    VIEW_FINISHED = "VIEW_FINISHED"
    VIEW_PAUSED = "VIEW_PAUSED"
    VIEW_RESUMED = "VIEW_RESUMED"
    LIKED = "LIKED"
    SEARCHED = "SEARCHED"


class DeviceType(str, Enum):
    MOBILE = "MOBILE"
    DESKTOP = "DESKTOP"
    TV = "TV"
    TABLET = "TABLET"


class MovieEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str
    movie_id: str
    event_type: EventType
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    device_type: DeviceType
    session_id: str
    progress_seconds: Optional[int] = None

    @field_validator('progress_seconds')
    @classmethod
    def validate_progress(cls, v, info):
        event_type = info.data.get('event_type')
        if event_type in [EventType.VIEW_STARTED, EventType.VIEW_FINISHED, 
                          EventType.VIEW_PAUSED, EventType.VIEW_RESUMED]:
            if v is None:
                raise ValueError(f'progress_seconds is required for {event_type}')
            if v < 0:
                raise ValueError('progress_seconds must be non-negative')
        return v

    def to_avro_dict(self) -> dict:
        """Convert to Avro-compatible dictionary"""
        return {
            'event_id': self.event_id,
            'user_id': self.user_id,
            'movie_id': self.movie_id,
            'event_type': self.event_type.value,
            'timestamp': int(self.timestamp.timestamp() * 1000),
            'device_type': self.device_type.value,
            'session_id': self.session_id,
            'progress_seconds': self.progress_seconds
        }


class MovieEventCreate(BaseModel):
    user_id: str
    movie_id: str
    event_type: EventType
    device_type: DeviceType
    session_id: str
    progress_seconds: Optional[int] = None
    timestamp: Optional[datetime] = None


class EventResponse(BaseModel):
    event_id: str
    status: str
    message: Optional[str] = None
