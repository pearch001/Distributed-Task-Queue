import logging
from datetime import datetime
from celery import Task
from celery_app import celery_app

# Configure logging
logger = logging.getLogger(__name__)


class CustomTaskBase(Task):
    """
    Custom base task class with before/after hooks.
    All tasks can inherit from this class to get automatic logging,
    timing, and custom behavior.
    """

    def before_start(self, task_id, args, kwargs):
        """Hook called before task execution starts"""
        logger.info(
            f"Task {self.name} [{task_id}] starting with args={args}, kwargs={kwargs}"
        )
        # Store start time for duration calculation
        self.start_time = datetime.utcnow()

    def on_success(self, retval, task_id, args, kwargs):
        """Hook called when task succeeds"""
        duration = (datetime.utcnow() - self.start_time).total_seconds()
        logger.info(
            f"Task {self.name} [{task_id}] succeeded in {duration:.2f}s. "
            f"Result: {retval}"
        )

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        """Hook called when task fails"""
        duration = (datetime.utcnow() - self.start_time).total_seconds()
        logger.error(
            f"Task {self.name} [{task_id}] failed after {duration:.2f}s. "
            f"Error: {exc}"
        )

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        """Hook called when task is retried"""
        logger.warning(
            f"Task {self.name} [{task_id}] is being retried. "
            f"Reason: {exc}"
        )

    def after_return(self, status, retval, task_id, args, kwargs, einfo):
        """Hook called after task returns (success or failure)"""
        logger.info(
            f"Task {self.name} [{task_id}] completed with status: {status}"
        )


# Apply custom base class to celery app
celery_app.Task = CustomTaskBase


# Worker Configuration
class WorkerConfig:
    """Advanced worker configuration for reliability and performance"""

    # Task Result Expiration Settings
    # Results are stored in Redis and expire after this time
    result_expires = 3600  # 1 hour (in seconds)

    # Worker Prefetch Multiplier
    # Number of tasks a worker will prefetch (fetch in advance)
    # Lower value = better task distribution but more overhead
    # Higher value = less overhead but potential uneven distribution
    # Formula: prefetch_count = concurrency * worker_prefetch_multiplier
    worker_prefetch_multiplier = 4

    # Task Acknowledgment Settings
    # task_acks_late = True means tasks are acknowledged AFTER completion
    # This ensures tasks are re-queued if worker crashes during execution
    # More reliable but can lead to duplicate execution
    task_acks_late = True

    # Acknowledge tasks on failure
    # If True, failed tasks are acknowledged (removed from queue)
    # If False, failed tasks remain in queue (could cause infinite loops)
    task_reject_on_worker_lost = True

    # Task time limits
    task_soft_time_limit = 300  # 5 minutes (raises exception)
    task_time_limit = 600  # 10 minutes (kills task)

    # Worker pool settings
    worker_max_tasks_per_child = 1000  # Restart worker after N tasks (memory leak prevention)
    worker_disable_rate_limits = False  # Enable rate limiting

    # Task compression
    task_compression = 'gzip'  # Compress task messages
    result_compression = 'gzip'  # Compress results

    # Task serialization
    task_serializer = 'json'
    result_serializer = 'json'
    accept_content = ['json']

    # Task tracking
    task_track_started = True  # Track when tasks start (not just when queued)
    task_send_sent_event = True  # Send event when task is sent to worker

    # Task result backend settings
    result_backend_transport_options = {
        'visibility_timeout': 3600,  # 1 hour
        'retry_policy': {
            'timeout': 5.0
        }
    }

    # Worker settings
    worker_log_format = '[%(asctime)s: %(levelname)s/%(processName)s] %(message)s'
    worker_task_log_format = '[%(asctime)s: %(levelname)s/%(processName)s][%(task_name)s(%(task_id)s)] %(message)s'

    # Task routing optimization
    task_routes = {
        # Route CPU-intensive tasks to specific queues
        'tasks.retry_tasks.*': {'queue': 'default'},
        'tasks.priority_tasks.urgent_task': {'queue': 'high_priority'},
        'tasks.priority_tasks.background_cleanup': {'queue': 'low_priority'},
    }

    # Task annotations for specific task configuration
    task_annotations = {
        'tasks.basic_tasks.add': {
            'rate_limit': '100/m',  # 100 tasks per minute
            'time_limit': 30,
            'soft_time_limit': 20,
        },
        'tasks.basic_tasks.process_data': {
            'rate_limit': '10/m',
            'time_limit': 120,
            'soft_time_limit': 90,
        },
        'tasks.retry_tasks.critical_task': {
            'acks_late': True,
            'reject_on_worker_lost': True,
        }
    }

    # Redis connection pool settings
    broker_transport_options = {
        'visibility_timeout': 3600,
        'max_connections': 50,
        'socket_keepalive': True,
        'socket_timeout': 5,
        'retry_on_timeout': True,
    }

    # Task result extended settings
    result_extended = True
    result_backend_always_retry = True

    # Optimization: Don't store task results for some tasks
    task_ignore_result = False  # Set to True for tasks that don't need results


# Apply worker configuration to Celery app
def configure_worker():
    """Apply worker configuration to the Celery app"""
    config = WorkerConfig()

    # Apply result expiration
    celery_app.conf.result_expires = config.result_expires

    # Apply worker prefetch multiplier
    celery_app.conf.worker_prefetch_multiplier = config.worker_prefetch_multiplier

    # Apply task acknowledgment settings
    celery_app.conf.task_acks_late = config.task_acks_late
    celery_app.conf.task_reject_on_worker_lost = config.task_reject_on_worker_lost

    # Apply time limits
    celery_app.conf.task_soft_time_limit = config.task_soft_time_limit
    celery_app.conf.task_time_limit = config.task_time_limit

    # Apply worker pool settings
    celery_app.conf.worker_max_tasks_per_child = config.worker_max_tasks_per_child
    celery_app.conf.worker_disable_rate_limits = config.worker_disable_rate_limits

    # Apply compression settings
    celery_app.conf.task_compression = config.task_compression
    celery_app.conf.result_compression = config.result_compression

    # Apply tracking settings
    celery_app.conf.task_track_started = config.task_track_started
    celery_app.conf.task_send_sent_event = config.task_send_sent_event

    # Apply result backend options
    celery_app.conf.result_backend_transport_options = config.result_backend_transport_options

    # Apply logging formats
    celery_app.conf.worker_log_format = config.worker_log_format
    celery_app.conf.worker_task_log_format = config.worker_task_log_format

    # Apply task annotations
    celery_app.conf.task_annotations = config.task_annotations

    # Apply broker transport options
    celery_app.conf.broker_transport_options = config.broker_transport_options

    # Apply result settings
    celery_app.conf.result_extended = config.result_extended
    celery_app.conf.result_backend_always_retry = config.result_backend_always_retry

    logger.info("Worker configuration applied successfully")


# Auto-configure when module is imported
configure_worker()


# Example task using custom base class
@celery_app.task(base=CustomTaskBase, bind=True)
def example_custom_task(self, x, y):
    """
    Example task that uses the custom base class.
    Automatically gets before/after hooks, logging, and timing.
    """
    import time
    time.sleep(2)
    return x + y
