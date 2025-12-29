import time
from celery_app import celery_app


@celery_app.task(queue='high_priority')
def urgent_task():
    """Urgent task that runs on high_priority queue"""
    time.sleep(2)
    return "Urgent task completed"


@celery_app.task(queue='default')
def normal_task():
    """Normal task that runs on default queue"""
    time.sleep(3)
    return "Normal task completed"


@celery_app.task(queue='low_priority')
def background_cleanup():
    """Background cleanup task that runs on low_priority queue"""
    time.sleep(10)
    return "Background cleanup completed"
