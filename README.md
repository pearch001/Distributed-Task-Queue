# Distributed Task Queue

A production-ready distributed task queue system built with Celery, Redis, FastAPI, and Docker.

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Quick Start](#quick-start)
- [Setup](#setup)
- [Queue Priority System](#queue-priority-system)
- [Adding New Tasks](#adding-new-tasks)
- [Docker Commands](#docker-commands)
- [Monitoring with Flower](#monitoring-with-flower)
- [API Usage](#api-usage)
- [Testing](#testing)
- [Project Structure](#project-structure)

## Overview

This project implements a scalable, production-ready distributed task queue that allows you to offload time-consuming tasks to background workers with advanced features like:

- **Priority Queues**: High, default, and low priority task execution
- **Scheduled Tasks**: Cron-based and interval-based task scheduling
- **Task Retry Logic**: Configurable retry with exponential backoff
- **Task Chaining**: Sequential and parallel task execution
- **Monitoring**: Real-time metrics and Flower dashboard
- **Reliability**: Task acknowledgment, result persistence, and worker crash recovery

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         CLIENT LAYER                            │
├─────────────────────────────────────────────────────────────────┤
│  FastAPI Application (Port 8000)                                │
│  - POST /tasks/submit      : Submit new tasks                   │
│  - GET  /tasks/{id}        : Check task status                  │
│  - GET  /health            : System health check                │
│  - GET  /metrics           : Task execution metrics             │
└────────────────────┬────────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────────┐
│                      MESSAGE BROKER                             │
├─────────────────────────────────────────────────────────────────┤
│  Redis (Port 6379)                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │high_priority │  │   default    │  │ low_priority │          │
│  │  (P: 10)     │  │   (P: 5)     │  │   (P: 1)     │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
│                                                                  │
│  ┌──────────────────────────────────────────────────┐          │
│  │  Result Backend & Metrics Storage                │          │
│  └──────────────────────────────────────────────────┘          │
└────────────────────┬────────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────────┐
│                       WORKER LAYER                              │
├─────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐│
│  │ Celery Worker 1 │  │ Celery Worker 2 │  │ Celery Worker N ││
│  │ (Concurrency: 4)│  │ (Concurrency: 4)│  │ (Concurrency: 4)││
│  └─────────────────┘  └─────────────────┘  └─────────────────┘│
│                                                                  │
│  ┌─────────────────┐                                            │
│  │  Celery Beat    │  (Scheduler for periodic tasks)           │
│  │  (RedBeat)      │                                            │
│  └─────────────────┘                                            │
└─────────────────────────────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────────┐
│                    MONITORING LAYER                             │
├─────────────────────────────────────────────────────────────────┤
│  Flower Dashboard (Port 5555)                                   │
│  - Real-time worker monitoring                                  │
│  - Task history and statistics                                  │
│  - Queue length visualization                                   │
│  - Worker pool management                                       │
└─────────────────────────────────────────────────────────────────┘
```

## Features

### Core Features
- ✅ **Priority Queues**: Three-tier priority system (high, default, low)
- ✅ **Task Scheduling**: Cron and interval-based task scheduling with RedBeat
- ✅ **Retry Logic**: Configurable retry with exponential backoff
- ✅ **Task Chaining**: Support for chains, groups, and chords
- ✅ **Result Persistence**: Redis-based result backend with configurable TTL
- ✅ **Metrics Tracking**: Comprehensive task execution metrics

### Reliability Features
- ✅ **Task Acknowledgment**: Late acknowledgment for crash recovery
- ✅ **Time Limits**: Soft and hard time limits per task
- ✅ **Worker Health**: Max tasks per child to prevent memory leaks
- ✅ **Compression**: Gzip compression for task messages and results
- ✅ **Connection Pooling**: Optimized Redis connection pool

### Monitoring Features
- ✅ **Flower Dashboard**: Real-time worker and task monitoring
- ✅ **Custom Metrics**: Track completed/failed tasks, average duration
- ✅ **Queue Length Monitoring**: Monitor queue depths per priority
- ✅ **Health Endpoints**: API health checks for workers and Redis

## Quick Start

### Using Docker (Recommended)

```bash
# 1. Clone and navigate to the project
cd distributedTaskQueue

# 2. Create .env file
cp .env.example .env

# 3. Start all services
docker-compose up -d

# 4. Check service status
docker-compose ps

# Services will be available at:
# - API: http://localhost:8000
# - Flower: http://localhost:5555
# - Redis: localhost:6379
```

### Local Development

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Create .env file
cp .env.example .env

# 3. Start Redis
redis-server

# 4. Start Celery worker
celery -A celery_app worker --loglevel=info --concurrency=4

# 5. Start Celery beat (in another terminal)
celery -A celery_app beat --loglevel=info --scheduler redbeat.RedBeatScheduler

# 6. Start Flower (in another terminal)
celery -A celery_app flower --port=5555

# 7. Start API (in another terminal)
uvicorn api.main:app --reload --port=8000
```

## Setup

### Prerequisites
- Python 3.11+
- Redis 7.0+
- Docker & Docker Compose (optional but recommended)

### Environment Variables

Create a `.env` file from `.env.example`:

```bash
REDIS_URL=redis://localhost:6379/0
CELERY_BROKER_URL=redis://localhost:6379/0
```

For Docker deployments, use:
```bash
REDIS_URL=redis://redis:6379/0
CELERY_BROKER_URL=redis://redis:6379/0
```

## Queue Priority System

The system implements a three-tier priority queue system:

| Queue Name      | Priority | Use Case                              | Examples                    |
|----------------|----------|---------------------------------------|-----------------------------|
| `high_priority`| 10       | Urgent, user-facing tasks             | Email sending, notifications|
| `default`      | 5        | Standard background tasks             | Data processing             |
| `low_priority` | 1        | Non-urgent, maintenance tasks         | Cleanup, reports            |

### How Priority Works

Workers fetch tasks from queues based on priority:
1. Worker checks `high_priority` queue first
2. If empty, checks `default` queue
3. If empty, checks `low_priority` queue

This ensures urgent tasks are processed first while preventing starvation of lower-priority tasks.

### Configuring Task Priority

**Method 1: Decorator-based routing**
```python
@celery_app.task(queue='high_priority')
def urgent_task():
    # This task will always go to high_priority queue
    pass
```

**Method 2: Route configuration in `celery_app.py`**
```python
celery_app.conf.task_routes = {
    'tasks.basic_tasks.send_email': {'queue': 'high_priority'},
    'tasks.basic_tasks.process_data': {'queue': 'low_priority'},
}
```

**Method 3: Dynamic queue selection via API**
```bash
curl -X POST http://localhost:8000/tasks/submit \
  -H "Content-Type: application/json" \
  -d '{
    "task_name": "tasks.basic_tasks.add",
    "params": {"x": 5, "y": 10},
    "queue": "high_priority"
  }'
```

## Adding New Tasks

### Step 1: Create a Task File

Create a new file in the `tasks/` directory:

```python
# tasks/my_tasks.py
from celery_app import celery_app
import time

@celery_app.task
def my_simple_task(param1, param2):
    """A simple task that does something"""
    time.sleep(2)
    result = param1 + param2
    return f"Processed: {result}"

@celery_app.task(bind=True, max_retries=3)
def my_task_with_retry(self, url):
    """A task with retry logic"""
    try:
        # Your logic here
        response = make_api_call(url)
        return response
    except Exception as exc:
        # Retry with exponential backoff
        raise self.retry(exc=exc, countdown=2 ** self.request.retries * 10)

@celery_app.task(queue='high_priority')
def my_urgent_task():
    """Task that runs on high priority queue"""
    # Your urgent logic here
    return "Urgent task completed"
```

### Step 2: Import the Task

Add the import to `celery_app.py` or `api/main.py`:

```python
# In api/main.py
import tasks.my_tasks
```

### Step 3: Submit via API or Directly

**Via API:**
```bash
curl -X POST http://localhost:8000/tasks/submit \
  -H "Content-Type: application/json" \
  -d '{
    "task_name": "tasks.my_tasks.my_simple_task",
    "params": {"param1": "hello", "param2": "world"}
  }'
```

**Directly in Python:**
```python
from tasks.my_tasks import my_simple_task

# Async execution
result = my_simple_task.delay("hello", "world")
print(f"Task ID: {result.id}")
print(f"Result: {result.get()}")
```

### Step 4: Add to Scheduled Tasks (Optional)

To schedule periodic execution, add to `celery_app.py`:

```python
celery_app.conf.beat_schedule = {
    'my-task-every-hour': {
        'task': 'tasks.my_tasks.my_simple_task',
        'schedule': crontab(minute=0, hour='*'),  # Every hour
        'args': ('param1', 'param2')
    },
}
```

## Docker Commands

### Basic Operations

```bash
# Start all services
docker-compose up -d

# View logs
docker-compose logs -f

# View logs for specific service
docker-compose logs -f worker
docker-compose logs -f api

# Stop all services
docker-compose down

# Stop and remove volumes
docker-compose down -v

# Restart a specific service
docker-compose restart worker

# Scale workers
docker-compose up -d --scale worker=3
```

### Building and Updating

```bash
# Rebuild images after code changes
docker-compose build

# Rebuild and restart
docker-compose up -d --build

# Rebuild specific service
docker-compose build worker
```

### Debugging

```bash
# Execute command in running container
docker-compose exec worker bash

# Check worker status
docker-compose exec worker celery -A celery_app inspect active

# Purge all tasks from queues
docker-compose exec worker celery -A celery_app purge

# Check registered tasks
docker-compose exec worker celery -A celery_app inspect registered
```

### Production Deployment

```bash
# Run in detached mode
docker-compose up -d

# View resource usage
docker-compose stats

# Check container health
docker-compose ps
```

## Monitoring with Flower

Flower provides a beautiful web-based monitoring interface for Celery.

### Access Flower Dashboard

Once running, access Flower at: **http://localhost:5555**

### Flower Features

#### 1. **Real-time Monitoring**
- View active, scheduled, and completed tasks
- Monitor worker status and pool size
- Track task execution rates

#### 2. **Task Management**
```
Tasks Tab:
- View all task types and their execution history
- Filter by task name, state, or time range
- Inspect individual task details (args, kwargs, result)
```

#### 3. **Worker Management**
```
Workers Tab:
- See all connected workers
- Monitor worker CPU and memory usage
- View worker configuration and active tasks
- Restart or shutdown workers
```

#### 4. **Queue Monitoring**
```
Queues Tab:
- View queue lengths for each priority queue
- Monitor message rates (in/out)
- Identify bottlenecks
```

#### 5. **Task Details**
```
For each task, view:
- Task ID and name
- Arguments and keyword arguments
- Execution time and duration
- Worker that executed the task
- Result or exception
- Retry count
```

### Flower API

Flower also provides a REST API:

```bash
# Get worker statistics
curl http://localhost:5555/api/workers

# Get task information
curl http://localhost:5555/api/tasks

# Get task by ID
curl http://localhost:5555/api/task/info/<task-id>
```

### Flower Configuration

Customize Flower in `docker-compose.yml`:

```yaml
flower:
  command: celery -A celery_app flower --port=5555 --basic_auth=user:password
```

## API Usage

### Submit a Task

```bash
curl -X POST http://localhost:8000/tasks/submit \
  -H "Content-Type: application/json" \
  -d '{
    "task_name": "tasks.basic_tasks.add",
    "params": {"x": 5, "y": 10}
  }'
```

Response:
```json
{
  "task_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "task_name": "tasks.basic_tasks.add",
  "status": "submitted"
}
```

### Check Task Status

```bash
curl http://localhost:8000/tasks/a1b2c3d4-e5f6-7890-abcd-ef1234567890
```

Response:
```json
{
  "task_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "SUCCESS",
  "result": 15,
  "error": null
}
```

### Get System Metrics

```bash
curl http://localhost:8000/metrics
```

Response:
```json
{
  "task_statistics": {
    "summary": {
      "total_completed": 150,
      "total_failed": 5,
      "timestamp": "2025-12-29T10:30:00"
    },
    "tasks": [
      {
        "task_name": "tasks.basic_tasks.add",
        "completed": 100,
        "failed": 2,
        "total": 102,
        "success_rate": 98.04,
        "average_duration": 0.15
      }
    ]
  },
  "queue_lengths": [
    {"queue_name": "high_priority", "length": 5, "priority": 10},
    {"queue_name": "default", "length": 20, "priority": 5},
    {"queue_name": "low_priority", "length": 10, "priority": 1}
  ],
  "active_workers": 3,
  "timestamp": "2025-12-29T10:30:00"
}
```

### Health Check

```bash
curl http://localhost:8000/health
```

Response:
```json
{
  "api_status": "healthy",
  "celery_status": "healthy",
  "active_workers": 3,
  "registered_tasks": 15
}
```

## Testing

### Run All Tests

```bash
# Using pytest
pytest tests/ -v

# With coverage
pytest tests/ -v --cov=tasks --cov-report=html
```

### Run Specific Test Class

```bash
pytest tests/test_tasks.py::TestBasicTasks -v
```

### Run Specific Test

```bash
pytest tests/test_tasks.py::TestBasicTasks::test_add_task -v
```

### Test Categories

- **Unit Tests**: Test individual tasks in isolation
- **Integration Tests**: Test task chains, groups, and chords
- **Retry Tests**: Test retry behavior with mocked failures
- **API Tests**: Test FastAPI endpoints

## Project Structure

```
distributedTaskQueue/
├── api/
│   ├── __init__.py
│   └── main.py                 # FastAPI application with endpoints
├── tasks/
│   ├── __init__.py
│   ├── basic_tasks.py          # Simple task examples
│   ├── priority_tasks.py       # Priority queue tasks
│   ├── scheduled_tasks.py      # Cron and interval tasks
│   ├── retry_tasks.py          # Tasks with retry logic
│   ├── chained_tasks.py        # Chains, groups, chords
│   └── utils.py                # Error handling decorators
├── monitoring/
│   ├── __init__.py
│   └── metrics.py              # Metrics collection and storage
├── tests/
│   ├── __init__.py
│   └── test_tasks.py           # Comprehensive test suite
├── celery_app.py               # Celery application configuration
├── config.py                   # Environment and configuration
├── worker_config.py            # Worker-specific configuration
├── Dockerfile                  # Container definition
├── docker-compose.yml          # Multi-service orchestration
├── requirements.txt            # Python dependencies
├── .env.example                # Environment variable template
└── README.md                   # This file
```

## Advanced Topics

### Task Composition Patterns

**Sequential Processing (Chain):**
```python
from celery import chain
from tasks.chained_tasks import task1, task2, task3

# task1 -> task2 -> task3
workflow = chain(task1.s(5), task2.s(), task3.s())
result = workflow.apply_async()
```

**Parallel Processing (Group):**
```python
from celery import group
from tasks.chained_tasks import multiply_by

# Run tasks in parallel
parallel = group(multiply_by.s(10, 2), multiply_by.s(10, 3))
result = parallel.apply_async()
```

**Parallel + Callback (Chord):**
```python
from celery import chord
from tasks.chained_tasks import multiply_by, sum_results

# Parallel tasks, then aggregate
workflow = chord([multiply_by.s(5, i) for i in range(5)])(sum_results.s())
result = workflow.apply_async()
```

### Custom Task Base Class

All tasks can inherit from `CustomTaskBase` for automatic logging:

```python
from worker_config import CustomTaskBase

@celery_app.task(base=CustomTaskBase, bind=True)
def my_logged_task(self, x):
    # Automatically logs start, success, failure, retry
    return x * 2
```

### Rate Limiting

Limit task execution rate:

```python
@celery_app.task(rate_limit='10/m')  # 10 tasks per minute
def rate_limited_task():
    pass
```

### Task Time Limits

Set execution time limits:

```python
@celery_app.task(time_limit=300, soft_time_limit=240)
def long_running_task():
    # Soft limit raises exception at 240s
    # Hard limit kills task at 300s
    pass
```

## Troubleshooting

### Workers Not Picking Up Tasks
```bash
# Check worker status
docker-compose exec worker celery -A celery_app inspect active

# Check registered tasks
docker-compose exec worker celery -A celery_app inspect registered

# Purge queues and restart
docker-compose exec worker celery -A celery_app purge
docker-compose restart worker
```

### Redis Connection Issues
```bash
# Test Redis connection
docker-compose exec redis redis-cli ping

# Check Redis logs
docker-compose logs redis
```

### Task Results Not Available
- Check `result_expires` in `worker_config.py`
- Verify Redis is running and accessible
- Check task configuration: `task_ignore_result` should be `False`

## Contributing

1. Create a new branch for your feature
2. Add tests for new functionality
3. Ensure all tests pass: `pytest tests/ -v`
4. Update documentation as needed
5. Submit a pull request

## License

MIT License - feel free to use this project for learning or production use.

## Resources

- [Celery Documentation](https://docs.celeryproject.org/)
- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [Redis Documentation](https://redis.io/documentation)
- [Flower Documentation](https://flower.readthedocs.io/)
