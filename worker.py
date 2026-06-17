import json
import time
import redis
from models import DistributedTask, TaskStatus

# Initialize Redis connection
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Queue Names
PRIMARY_QUEUE = "task_queue"
PROCESSING_QUEUE = "tasks:queue:processing"
DLQ = "tasks:queue:dead_letter"
DELAYED_SET = "tasks:queue:delayed"  # Sorted Set for backoff delays


def execute_job(task: DistributedTask):
    """Simulates real backend processing logic."""
    print(f"🔨 [{task.task_id}] Executing {task.task_type}...")
    
    # Force a failure if the payload contains an error flag for testing
    if task.payload.get("force_fail") is True:
        raise RuntimeError("Database timeout connection error.")
        
    # Simulate a successful heavy processing job
    time.sleep(1)
    print(f"✅ [{task.task_id}] Finished successfully!")


def handle_failure(task: DistributedTask, error_msg: str, raw_task_json: str):
    """Calculates backoff or exiles the task to the Dead Letter Queue."""
    task.retries += 1
    task.last_error = error_msg

    if task.retries > task.max_retries:
        # EXHAUSTED: Move to DLQ
        task.status = TaskStatus.DEAD_LETTER
        print(f"🚨 [{task.task_id}] Out of retries. Moving to Dead Letter Queue (DLQ).")
        r.rpush(DLQ, task.to_redis_json())
    else:
        # RETRY: Calculate Exponential Backoff (2^retries)
        backoff_seconds = 2 ** task.retries
        task.status = TaskStatus.PENDING
        
        # Calculate future timestamp when this task is allowed to run again
        run_at_timestamp = time.time() + backoff_seconds
        
        print(f"⚠️ [{task.task_id}] Failed. Retry {task.retries}/{task.max_retries}. "
              f"Backing off for {backoff_seconds}s...")
        
        # Add to the sorted set (Score = Epoch timestamp when it should run)
        r.zadd(DELAYED_SET, {task.to_redis_json(): run_at_timestamp})

    # Always remove the original item from the processing tracking queue
    r.lrem(PROCESSING_QUEUE, 1, raw_task_json)


def run_worker():
    print("🚀 Worker node online. Awaiting tasks...")
    
    while True:
        # 1. Atomically fetch from primary queue and move to processing tracking
        # timeout=1 prevents infinite blocking so script can be interrupted easily
        raw_task = r.brpoplpush(PRIMARY_QUEUE, PROCESSING_QUEUE, timeout=1)
        
        if not raw_task:
            continue

        # 2. Reconstruct Pydantic object
        task = DistributedTask.from_redis_json(raw_task)
        task.status = TaskStatus.PROCESSING
        
        try:
            execute_job(task)
            
            # Success Cleanup
            task.status = TaskStatus.COMPLETED
            
            # Update the central hash so the API knows it succeeded
            r.hset("tasks:metadata", task.task_id, task.to_redis_json())
            r.lrem(PROCESSING_QUEUE, 1, raw_task)
            
        except Exception as e:
            handle_failure(task, str(e), raw_task)


if __name__ == "__main__":
    run_worker()