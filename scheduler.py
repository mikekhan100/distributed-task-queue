import time
import redis
from models import DistributedTask, TaskStatus

# Initialize Redis connection
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Queue Names matching worker.py
PRIMARY_QUEUE = "task_queue"
DELAYED_SET = "tasks:queue:delayed"


def poll_delayed_tasks():
    """Checks for delayed tasks whose backoff timers have expired and moves them to the main queue."""
    now = time.time()

    # 1. Fetch tasks from the ZSET where the score is between 0 and 'now'
    # zrangebyscore returns a list of matching JSON strings
    # We pass withscores=True to inspect the timestamps if needed
    matured_tasks = r.zrangebyscore(DELAYED_SET, 0, now)

    if not matured_tasks:
        return

    print(f"⏰ Found {len(matured_tasks)} task(s) ready for retry processing.")

    for raw_task in matured_tasks:
        try:
            # 2. Reconstruct the task to safely inspect or log it
            task = DistributedTask.from_redis_json(raw_task)
            
            # Use a Redis transaction (pipeline) to ensure atomicity.
            # We want to remove it from the ZSET and push it to the list safely.
            pipe = r.pipeline()
            pipe.zrem(DELAYED_SET, raw_task)
            pipe.rpush(PRIMARY_QUEUE, raw_task)
            pipe.execute()

            print(f"🔄 [Scheduler] Promoted Task {task.task_id} back to primary queue.")

        except Exception as e:
            print(f"❌ [Scheduler] Error promoting task: {str(e)}")


def run_scheduler():
    print("⏳ Scheduler daemon online. Monitoring backoff queues...")
    while True:
        poll_delayed_tasks()
        # Sleep briefly to avoid pinning the CPU with endless rapid-fire queries
        time.sleep(1)


if __name__ == "__main__":
    run_scheduler()