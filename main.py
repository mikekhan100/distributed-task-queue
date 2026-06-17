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

import asyncio
from fastapi import WebSocket, WebSocketDisconnect

# Queue Names matching worker/scheduler
PROCESSING_QUEUE = "tasks:queue:processing"
DLQ = "tasks:queue:dead_letter"
DELAYED_SET = "tasks:queue:delayed"

@app.post("/tasks/dlq/replay", status_code=status.HTTP_200_OK)
async def replay_dlq_tasks():
    """
    Operator Endpoint: Pulls all tasks out of the Dead Letter Queue,
    resets their retry counters, and enqueues them back into the primary loop.
    """
    replayed_count = 0
    
    # We use a loop to drain the list entirely
    while True:
        # LPOP removes and returns the first element of the DLQ list
        raw_task = r.lpop(DLQ)
        
        if not raw_task:
            break  # Queue is entirely empty
            
        try:
            # Reconstruct and fix the metadata
            task = DistributedTask.from_redis_json(raw_task)
            task.status = TaskStatus.PENDING
            task.retries = 0
            task.last_error = None
            
            # Convert back to JSON
            updated_task_json = task.to_redis_json()
            
            # Atomically update central registry and push to main execution queue
            pipe = r.pipeline()
            pipe.hset(TASK_METADATA_KEY, task.task_id, updated_task_json)
            pipe.rpush(PRIMARY_QUEUE, updated_task_json)
            pipe.execute()
            
            replayed_count += 1
            
        except Exception as e:
            # If an individual serialization fails, don't crash the whole drain process
            print(f"❌ Failed to parse DLQ task during replay: {str(e)}")
            continue

    return {
        "status": "success",
        "message": f"Successfully replayed {replayed_count} tasks from the DLQ back to the primary queue."
    }

@app.websocket("/ws/dashboard")
async def dashboard_websocket(websocket: WebSocket):
    """
    Streams live orchestrator metrics to the frontend dashboard 
    over a persistent WebSocket connection.
    """
    await websocket.accept()
    print("🔌 Dashboard client connected via WebSocket.")
    
    try:
        while True:
            # 1. Gather live lengths and counts directly from Redis
            metrics = {
                "primary_queue_depth": r.llen(PRIMARY_QUEUE),
                "processing_queue_depth": r.llen(PROCESSING_QUEUE),
                "delayed_set_count": r.zcard(DELAYED_SET),
                "dlq_count": r.llen(DLQ),
            }
            
            # 2. Push the metrics dictionary as JSON over the socket
            await websocket.send_json(metrics)
            
            # 3. Broadcast update interval (1 second)
            await asyncio.sleep(1)
            
    except WebSocketDisconnect:
        print("🔌 Dashboard client disconnected.")