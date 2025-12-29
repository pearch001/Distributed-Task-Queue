import time
from celery_app import celery_app


@celery_app.task
def daily_report():
    """Generate daily report - scheduled to run every day at 9 AM"""
    time.sleep(2)
    return "Daily report generated successfully"


@celery_app.task
def cleanup_old_data():
    """Clean up old data - runs every 6 hours"""
    time.sleep(5)
    return "Old data cleanup completed"


@celery_app.task
def health_check():
    """System health check - runs every 5 minutes"""
    return "System health check passed"
