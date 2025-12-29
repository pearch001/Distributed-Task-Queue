import logging
from functools import wraps
from celery import signals

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def task_error_handler(func):
    """
    Decorator for task error handling that:
    - Logs task failures
    - Sends notifications on max retries exceeded
    - Tracks retry attempts
    """
    @wraps(func)
    def wrapper(self, *args, **kwargs):
        task_name = self.name
        task_id = self.request.id
        retry_count = self.request.retries

        try:
            logger.info(f"Task {task_name} [{task_id}] starting (attempt {retry_count + 1})")
            result = func(self, *args, **kwargs)
            logger.info(f"Task {task_name} [{task_id}] completed successfully")
            return result

        except Exception as exc:
            logger.error(
                f"Task {task_name} [{task_id}] failed on attempt {retry_count + 1}: {str(exc)}"
            )

            # Check if max retries exceeded
            max_retries = self.max_retries
            if max_retries is not None and retry_count >= max_retries:
                logger.critical(
                    f"Task {task_name} [{task_id}] exceeded max retries ({max_retries}). "
                    f"Final error: {str(exc)}"
                )
                send_failure_notification(task_name, task_id, exc, retry_count)

            raise

    return wrapper


def send_failure_notification(task_name, task_id, exception, retry_count):
    """
    Send notification when a task fails after max retries
    In production, this could send emails, Slack messages, etc.
    """
    message = (
        f"TASK FAILURE ALERT\n"
        f"Task: {task_name}\n"
        f"Task ID: {task_id}\n"
        f"Retry attempts: {retry_count}\n"
        f"Error: {str(exception)}\n"
        f"Status: Max retries exceeded"
    )
    logger.critical(message)
    # TODO: Implement actual notification system (email, Slack, PagerDuty, etc.)


# Celery signals for global error handling
@signals.task_failure.connect
def task_failure_handler(sender=None, task_id=None, exception=None, args=None,
                         kwargs=None, traceback=None, einfo=None, **kw):
    """Global handler for all task failures"""
    logger.error(
        f"Global failure handler: Task {sender.name} [{task_id}] failed with {exception}"
    )


@signals.task_retry.connect
def task_retry_handler(sender=None, task_id=None, reason=None, einfo=None, **kwargs):
    """Global handler for task retries"""
    logger.warning(
        f"Task {sender.name} [{task_id}] is being retried. Reason: {reason}"
    )


@signals.task_success.connect
def task_success_handler(sender=None, result=None, **kwargs):
    """Global handler for successful task completion"""
    logger.info(f"Task {sender.name} completed successfully with result: {result}")


# Retry attempt tracker
class RetryTracker:
    """Tracks retry attempts across tasks"""

    def __init__(self):
        self.retry_stats = {}

    def record_retry(self, task_name, task_id, retry_count):
        """Record a retry attempt"""
        if task_name not in self.retry_stats:
            self.retry_stats[task_name] = []

        self.retry_stats[task_name].append({
            'task_id': task_id,
            'retry_count': retry_count
        })

    def get_stats(self, task_name=None):
        """Get retry statistics"""
        if task_name:
            return self.retry_stats.get(task_name, [])
        return self.retry_stats


# Global retry tracker instance
retry_tracker = RetryTracker()
