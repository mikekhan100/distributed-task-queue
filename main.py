import json
from typing import Any, Optional
from pydantic import BaseModel, Field
from fastapi import FastAPI, HTTPException, status
import redis

from models import DistributedTask, TaskStatus

app = FastAPI(
    title="Distributed Task Orchestrator",
    description="Control Plane API for dispatching and monitoring background tasks",
    version="1.0.0"
)

# Connect to local Redis instance
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Queue and Storage Keys
PRIMARY_QUEUE = "task_queue"
TASK_METADATA_KEY = "tasks:metadata"  # Redis Hash to store latest task states


class TaskCreate(BaseModel):
    """The incoming request payload payload from API clients."""
    task_type: str = Field(..., examples=["video_encoding", "data_export", "send_email"])
    payload: dict[str, Any] = Field(..., examples=[{"file_path": "/videos/clip.mp4", "force_fail": False}])
    max_retries: int = Field(default=3, ge=1, le=10)


@app.post("/tasks", response_model=DistributedTask, status_code=status.HTTP_201_CREATED)
async def create_task(task_input: TaskCreate):
    """
    Ingests a new background job, registers its metadata, 
    and pushes it onto the primary execution queue.
    """
    try:
        # 1. Instantiate the task (which generates a fresh UUID via default_factory)
        new_task = DistributedTask(
            task_type=task_input.task_type,
            payload=task_input.payload,
            max_retries=task_input.max_retries
        )
        
        task_json = new_task.to_redis_json()
        
        # 2. Store the tracking state inside a persistent Redis Hash 
        # mapping: Field(task_id) -> Value(task_json)
        r.hset(TASK_METADATA_KEY, new_task.task_id, task_json)
        
        # 3. Enqueue the task JSON for the workers to consume
        r.rpush(PRIMARY_QUEUE, task_json)
        
        return new_task

    except redis.RedisError as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Broker connection failure: {str(e)}"
        )


@app.get("/tasks/{task_id}", response_model=DistributedTask)
async def get_task_status(task_id: str):
    """
    Fetches the current runtime status, retry count, and error history of a task.
    """
    task_json = r.hget(TASK_METADATA_KEY, task_id)
    
    if not task_json:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task with ID {task_id} not found."
        )
        
    return DistributedTask.from_redis_json(task_json)