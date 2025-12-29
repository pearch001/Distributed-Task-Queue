from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
from celery.result import AsyncResult
from celery_app import celery_app
from monitoring.metrics import get_metrics_summary, metrics
import redis
from config import REDIS_URL

# Import tasks to ensure they're registered
import tasks.basic_tasks
import tasks.priority_tasks
import tasks.scheduled_tasks
import tasks.retry_tasks

# Redis client for queue length inspection
redis_client = redis.from_url(REDIS_URL)

app = FastAPI(
    title="Distributed Task Queue API",
    description="API for submitting and monitoring Celery tasks",
    version="1.0.0"
)


class TaskSubmission(BaseModel):
    task_name: str
    params: Optional[Dict[str, Any]] = {}
    queue: Optional[str] = None


class TaskResponse(BaseModel):
    task_id: str
    task_name: str
    status: str


class TaskStatusResponse(BaseModel):
    task_id: str
    status: str
    result: Optional[Any] = None
    error: Optional[str] = None


class HealthResponse(BaseModel):
    api_status: str
    celery_status: str
    active_workers: int
    registered_tasks: int


class QueueLength(BaseModel):
    queue_name: str
    length: int
    priority: int


class MetricsResponse(BaseModel):
    task_statistics: Dict[str, Any]
    queue_lengths: List[QueueLength]
    active_workers: int
    timestamp: str


@app.post("/tasks/submit", response_model=TaskResponse)
async def submit_task(submission: TaskSubmission):
    """
    Submit a task to the queue

    Example request:
    {
        "task_name": "tasks.basic_tasks.add",
        "params": {"x": 5, "y": 10},
        "queue": "default"
    }
    """
    try:
        # Get the task by name
        task = celery_app.tasks.get(submission.task_name)

        if not task:
            raise HTTPException(
                status_code=404,
                detail=f"Task '{submission.task_name}' not found"
            )

        # Submit task with optional queue specification
        if submission.queue:
            result = task.apply_async(
                kwargs=submission.params,
                queue=submission.queue
            )
        else:
            result = task.apply_async(kwargs=submission.params)

        return TaskResponse(
            task_id=result.id,
            task_name=submission.task_name,
            status="submitted"
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to submit task: {str(e)}"
        )


@app.get("/tasks/{task_id}", response_model=TaskStatusResponse)
async def get_task_status(task_id: str):
    """
    Get the status and result of a task

    Possible statuses: PENDING, STARTED, SUCCESS, FAILURE, RETRY, REVOKED
    """
    try:
        result = AsyncResult(task_id, app=celery_app)

        response = TaskStatusResponse(
            task_id=task_id,
            status=result.state
        )

        if result.successful():
            response.result = result.result
        elif result.failed():
            response.error = str(result.info)

        return response

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get task status: {str(e)}"
        )


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """
    Check the health of the API and Celery workers
    """
    try:
        # Check Celery workers
        inspect = celery_app.control.inspect()
        active_workers = inspect.active()

        # Count active workers
        worker_count = len(active_workers) if active_workers else 0

        # Count registered tasks
        registered_tasks = len(celery_app.tasks)

        # Determine Celery status
        celery_status = "healthy" if worker_count > 0 else "no_workers"

        return HealthResponse(
            api_status="healthy",
            celery_status=celery_status,
            active_workers=worker_count,
            registered_tasks=registered_tasks
        )

    except Exception as e:
        return HealthResponse(
            api_status="healthy",
            celery_status="error",
            active_workers=0,
            registered_tasks=0
        )


@app.get("/metrics", response_model=MetricsResponse)
async def get_metrics():
    """
    Get comprehensive system metrics including:
    - Task execution statistics (completed, failed, success rate, avg duration)
    - Queue lengths for each priority queue
    - Active workers count
    """
    try:
        # Get task execution statistics
        task_stats = get_metrics_summary()

        # Get queue lengths for each priority queue
        queue_info = [
            {"queue_name": "high_priority", "priority": 10},
            {"queue_name": "default", "priority": 5},
            {"queue_name": "low_priority", "priority": 1}
        ]

        queue_lengths = []
        for queue in queue_info:
            # Get queue length from Redis
            queue_key = queue["queue_name"]
            length = redis_client.llen(queue_key)

            queue_lengths.append(QueueLength(
                queue_name=queue["queue_name"],
                length=length,
                priority=queue["priority"]
            ))

        # Get active workers count
        inspect = celery_app.control.inspect()
        active_workers = inspect.active()
        worker_count = len(active_workers) if active_workers else 0

        return MetricsResponse(
            task_statistics=task_stats,
            queue_lengths=queue_lengths,
            active_workers=worker_count,
            timestamp=task_stats["summary"]["timestamp"]
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get metrics: {str(e)}"
        )


@app.get("/")
async def root():
    """Root endpoint with API information"""
    return {
        "message": "Distributed Task Queue API",
        "version": "1.0.0",
        "endpoints": {
            "submit_task": "POST /tasks/submit",
            "get_task_status": "GET /tasks/{task_id}",
            "health_check": "GET /health",
            "metrics": "GET /metrics"
        }
    }
