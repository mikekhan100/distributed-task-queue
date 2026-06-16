# Distributed Task Queue

A fault-tolerant, distributed task orchestration engine built with Python, FastAPI, and Redis.

## Features Completed So Far
- **Decoupled Architecture:** Separate worker and scheduling processes.
- **Reliable Queue Pattern:** Uses Redis `BRPOPLPUSH` to ensure tasks are not lost if a worker crashes mid-execution.
- **Exponential Backoff:** Failed tasks automatically back off ($2^{\text{retries}}$ seconds) using a Redis Sorted Set (ZSET).
- **Dead Letter Queue (DLQ):** Tasks that exhaust their maximum retries are safely exiled for isolation.

## How to Run (Core Engine)
1. Start Redis locally (Port 6379)
2. Activate your virtual environment and install dependencies.
3. Run the worker: `python worker.py`
4. Run the scheduler: `python scheduler.py`
5. Push a test task: `python main.py`