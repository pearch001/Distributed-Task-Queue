import json
import time
from datetime import datetime, timedelta
from typing import Dict, Optional
import redis
from celery import signals
from config import REDIS_URL

# Initialize Redis connection for metrics storage
redis_client = redis.from_url(REDIS_URL, decode_responses=True)

# Metric key prefixes
METRICS_PREFIX = "celery:metrics"
COMPLETED_TASKS_KEY = f"{METRICS_PREFIX}:completed"
FAILED_TASKS_KEY = f"{METRICS_PREFIX}:failed"
TASK_DURATION_KEY = f"{METRICS_PREFIX}:duration"
TASK_START_TIME_KEY = f"{METRICS_PREFIX}:start_time"


class TaskMetrics:
    """Track and store Celery task metrics in Redis"""

    def __init__(self, redis_client):
        self.redis = redis_client

    def increment_completed(self, task_name: str):
        """Increment completed task counter for a specific task"""
        key = f"{COMPLETED_TASKS_KEY}:{task_name}"
        self.redis.incr(key)
        # Also increment total
        self.redis.incr(f"{COMPLETED_TASKS_KEY}:total")

    def increment_failed(self, task_name: str):
        """Increment failed task counter for a specific task"""
        key = f"{FAILED_TASKS_KEY}:{task_name}"
        self.redis.incr(key)
        # Also increment total
        self.redis.incr(f"{FAILED_TASKS_KEY}:total")

    def record_task_duration(self, task_name: str, duration: float):
        """Record task duration and update average"""
        # Store individual duration in a sorted set with timestamp as score
        duration_key = f"{TASK_DURATION_KEY}:{task_name}"
        timestamp = time.time()
        self.redis.zadd(duration_key, {str(duration): timestamp})

        # Keep only last 1000 durations per task to avoid unlimited growth
        self.redis.zremrangebyrank(duration_key, 0, -1001)

    def get_completed_count(self, task_name: Optional[str] = None) -> int:
        """Get completed task count"""
        if task_name:
            key = f"{COMPLETED_TASKS_KEY}:{task_name}"
        else:
            key = f"{COMPLETED_TASKS_KEY}:total"

        count = self.redis.get(key)
        return int(count) if count else 0

    def get_failed_count(self, task_name: Optional[str] = None) -> int:
        """Get failed task count"""
        if task_name:
            key = f"{FAILED_TASKS_KEY}:{task_name}"
        else:
            key = f"{FAILED_TASKS_KEY}:total"

        count = self.redis.get(key)
        return int(count) if count else 0

    def get_average_duration(self, task_name: str) -> float:
        """Calculate average task duration"""
        duration_key = f"{TASK_DURATION_KEY}:{task_name}"
        durations = self.redis.zrange(duration_key, 0, -1)

        if not durations:
            return 0.0

        total_duration = sum(float(d) for d in durations)
        return total_duration / len(durations)

    def get_task_stats(self, task_name: str) -> Dict:
        """Get comprehensive stats for a specific task"""
        completed = self.get_completed_count(task_name)
        failed = self.get_failed_count(task_name)
        avg_duration = self.get_average_duration(task_name)

        total = completed + failed
        success_rate = (completed / total * 100) if total > 0 else 0

        return {
            "task_name": task_name,
            "completed": completed,
            "failed": failed,
            "total": total,
            "success_rate": round(success_rate, 2),
            "average_duration": round(avg_duration, 2)
        }

    def get_all_stats(self) -> Dict:
        """Get overall system statistics"""
        return {
            "total_completed": self.get_completed_count(),
            "total_failed": self.get_failed_count(),
            "timestamp": datetime.utcnow().isoformat()
        }

    def record_task_start(self, task_id: str):
        """Record task start time"""
        key = f"{TASK_START_TIME_KEY}:{task_id}"
        self.redis.setex(key, 86400, time.time())  # Expire after 24 hours

    def get_task_start_time(self, task_id: str) -> Optional[float]:
        """Get task start time"""
        key = f"{TASK_START_TIME_KEY}:{task_id}"
        start_time = self.redis.get(key)
        return float(start_time) if start_time else None

    def reset_metrics(self, task_name: Optional[str] = None):
        """Reset metrics for a specific task or all tasks"""
        if task_name:
            # Reset specific task metrics
            self.redis.delete(f"{COMPLETED_TASKS_KEY}:{task_name}")
            self.redis.delete(f"{FAILED_TASKS_KEY}:{task_name}")
            self.redis.delete(f"{TASK_DURATION_KEY}:{task_name}")
        else:
            # Reset all metrics
            pattern = f"{METRICS_PREFIX}:*"
            keys = self.redis.keys(pattern)
            if keys:
                self.redis.delete(*keys)


# Global metrics instance
metrics = TaskMetrics(redis_client)


# Celery signal handlers for automatic metric tracking
@signals.task_prerun.connect
def task_prerun_handler(sender=None, task_id=None, task=None, **kwargs):
    """Record task start time when task begins"""
    metrics.record_task_start(task_id)


@signals.task_success.connect
def task_success_handler(sender=None, result=None, **kwargs):
    """Track successful task completion and duration"""
    task_name = sender.name
    task_id = sender.request.id

    # Increment completed counter
    metrics.increment_completed(task_name)

    # Calculate and record duration
    start_time = metrics.get_task_start_time(task_id)
    if start_time:
        duration = time.time() - start_time
        metrics.record_task_duration(task_name, duration)


@signals.task_failure.connect
def task_failure_handler(sender=None, task_id=None, exception=None, **kwargs):
    """Track failed tasks"""
    task_name = sender.name
    metrics.increment_failed(task_name)


def get_metrics_summary() -> Dict:
    """Get a summary of all metrics"""
    all_stats = metrics.get_all_stats()

    # Get list of all task types with metrics
    completed_keys = redis_client.keys(f"{COMPLETED_TASKS_KEY}:*")
    task_names = set()

    for key in completed_keys:
        task_name = key.replace(f"{COMPLETED_TASKS_KEY}:", "")
        if task_name != "total":
            task_names.add(task_name)

    # Get stats for each task
    task_stats = []
    for task_name in task_names:
        task_stats.append(metrics.get_task_stats(task_name))

    return {
        "summary": all_stats,
        "tasks": task_stats
    }
