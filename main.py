import redis
from models import DistributedTask

# 1. Connect to our local Docker Redis instance
# 'localhost' works because we mapped the port 6379 to our machine
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# 2. Create a new task using our Pydantic model
task_to_send = DistributedTask(
    task_type="video_encoding",
    payload={"file_path": "/videos/clip.mp4", "force_fail": True}, # Added flag
    max_retries=3
)

print(f"Creating Task: {task_to_send.task_id}...")

# 3. Convert our Pydantic model to a JSON string
json_data = task_to_send.to_redis_json()

# 4. Push it to a Redis List named 'task_queue'
# 'rpush' stands for "Right Push", adding it to the end of the list
r.rpush("task_queue", json_data)

print("🚀 Task successfully pushed to Redis queue!")
print(f"Current Queue Length: {r.llen('task_queue')}")