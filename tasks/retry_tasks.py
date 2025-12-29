import random
from celery_app import celery_app
from celery.exceptions import Retry


class NetworkError(Exception):
    """Custom exception for network errors"""
    pass


class TimeoutError(Exception):
    """Custom exception for timeout errors"""
    pass


@celery_app.task(bind=True, max_retries=3, default_retry_delay=10)
def api_call_with_retry(self):
    """
    API call with retry logic - max 3 retries with exponential backoff
    Retries on any exception with exponential backoff: 10s, 20s, 40s
    """
    try:
        # Simulate API call that might fail
        if random.random() < 0.6:
            raise NetworkError("API connection failed")
        return "API call successful"
    except Exception as exc:
        # Exponential backoff: retry_backoff=True, retry_backoff_max=600
        raise self.retry(exc=exc, countdown=2 ** self.request.retries * 10)


@celery_app.task(bind=True, max_retries=5, autoretry_for=(NetworkError, TimeoutError))
def flaky_operation(self):
    """
    Flaky operation that retries only on specific exceptions
    Automatically retries on NetworkError and TimeoutError only
    """
    # Simulate operation that might fail with specific errors
    rand_val = random.random()
    if rand_val < 0.3:
        raise NetworkError("Network connection lost")
    elif rand_val < 0.5:
        raise TimeoutError("Operation timed out")
    elif rand_val < 0.6:
        raise ValueError("This error will NOT trigger a retry")

    return "Flaky operation completed successfully"


@celery_app.task(bind=True, max_retries=None)
def critical_task(self):
    """
    Critical task that retries infinitely with 60 second delay
    Will never give up until it succeeds
    """
    try:
        # Simulate critical operation
        if random.random() < 0.8:
            raise Exception("Critical task failed, will retry")
        return "Critical task completed"
    except Exception as exc:
        # Retry indefinitely with 60 second delay
        raise self.retry(exc=exc, countdown=60, max_retries=None)
