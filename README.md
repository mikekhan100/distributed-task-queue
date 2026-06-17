# Distributed Task Queue

A fault-tolerant, distributed task orchestration engine built with Python, FastAPI, and Redis.  This system implements production-grade backend design patterns to handle long-running async background jobs across multiple distributed worker nodes.

## 🏗️ System Architecture & Data Flow

The project is entirely decoupled into separate functional layers that communicate asynchronously via Redis:

- **API Control Plane:** Ingests jobs, updates states, and hosts administrative interfaces.
- **Worker Daemons:** Independent, stateless consumers that pull tasks, execute payloads, and handle failures safely.
- **Scheduler Daemon:** An event loop tracking deferred execution metrics and exponential backoff timelines.
- **WebSocket Stream:** A persistent, low-overhead push pipeline delivering telemetry directly to an operator UI.

### Key Fault-Tolerance Design Patterns

1. **The Reliable Queue Pattern (Zero Data Loss):** Instead of using standard destructive pops (`LPOP`), workers execute tasks via an atomic `BRPOPLPUSH` into an in-flight tracking queue.  If a worker process kills or crashes mid-job, the task metadata is fully preserved in the tracking list for operational recovery.
2. **Exponential Backoff Retries:**
   Failed jobs calculate a deferred delay time ($2^{\text{retries}}$ seconds).  Instead of hammering downstream systems with a "thundering herd," tasks are scheduled into a Redis Sorted Set (`ZSET`) using the epoch runtime timestamp as their sort score.
3. **Dead Letter Queue (DLQ) Isolation:**
   Once a task completely exhausts its `max_retries` allocation, it is permanently isolated into a specific Dead Letter list (`tasks:queue:dead_letter`).  This prevents "poison pill" tasks from infinitely blocking your healthy primary pipelines.
4. **Administrative Replayability:**
   Includes an operator endpoint (`/tasks/dlq/replay`) capable of draining the DLQ, resetting execution tracking state, and re-injecting jobs back into the active queue.

## 🛠️ Installation & Setup

### 1. Prerequisites
Ensure you have Python 3.10+ installed and a local Redis instance running on port `6379`.

```bash
# Start Redis via Docker quickly
docker run --name local-redis -p 6379:6379 -d redis:7-alpine
```

### 2. Install Dependencies
```bash
# Clone and enter directory
cd distributed-task-queue

# Install exact requirements inside your virtual environment
pip install fastapi "uvicorn[standard]" redis pydantic
```

### 3. Running the Engine (Multi-Terminal Execution)
To see the system scale, open separate terminal tabs and run each component:
```bash
# Terminal 1: Launch the API Control Plane & UI Server
python -m uvicorn main:app --reload

# Terminal 2: Initialize a Background Worker
python worker.py

# Terminal 3: Initialize the Backoff Scheduler Loop
python scheduler.py
```
Now navigate to http://127.0.0.1:8000/dashboard to monitor the system state live!