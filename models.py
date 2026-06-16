import uuid
from enum import Enum
from typing import Any, Optional
from pydantic import BaseModel, Field


class TaskStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"


class DistributedTask(BaseModel):
    task_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_type: str
    payload: dict[str, Any]
    status: TaskStatus = TaskStatus.PENDING
    retries: int = 0
    max_retries: int = 3
    last_error: Optional[str] = None

    def to_redis_json(self) -> str:
        """Converts the Pydantic model into a JSON string ready for Redis storage."""
        return self.model_dump_json()

    @classmethod
    def from_redis_json(cls, json_str: str) -> "DistributedTask":
        """Takes a JSON string from Redis and reconstructs the Pydantic model."""
        return cls.model_validate_json(json_str)