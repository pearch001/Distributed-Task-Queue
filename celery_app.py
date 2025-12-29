from celery import Celery
from kombu import Queue
from celery.schedules import crontab
from config import CeleryConfig, REDIS_URL

# Initialize Celery instance
celery_app = Celery('distributed_task_queue')

# Load configuration from CeleryConfig class
celery_app.config_from_object(CeleryConfig)

# Define priority queues
celery_app.conf.task_queues = (
    Queue('high_priority', priority=10),
    Queue('default', priority=5),
    Queue('low_priority', priority=1),
)

# Set default queue
celery_app.conf.task_default_queue = 'default'
celery_app.conf.task_default_priority = 5

# Task routing configuration
celery_app.conf.task_routes = {
    'tasks.basic_tasks.send_email': {'queue': 'high_priority'},
    'tasks.basic_tasks.process_data': {'queue': 'low_priority'},
}

# Celery Beat configuration
celery_app.conf.beat_scheduler = 'redbeat.RedBeatScheduler'
celery_app.conf.redbeat_redis_url = REDIS_URL

# Beat schedule configuration
celery_app.conf.beat_schedule = {
    'cleanup-every-hour': {
        'task': 'tasks.priority_tasks.background_cleanup',
        'schedule': crontab(minute=0, hour='*'),  # Every hour
    },
    'add-numbers-every-minute': {
        'task': 'tasks.basic_tasks.add',
        'schedule': 60.0,  # Every 60 seconds
        'args': (10, 20)
    },
    'daily-report-9am': {
        'task': 'tasks.scheduled_tasks.daily_report',
        'schedule': crontab(minute=0, hour=9),  # Every day at 9 AM
    },
    'cleanup-old-data-every-6-hours': {
        'task': 'tasks.scheduled_tasks.cleanup_old_data',
        'schedule': crontab(minute=0, hour='*/6'),  # Every 6 hours
    },
    'health-check-every-5-minutes': {
        'task': 'tasks.scheduled_tasks.health_check',
        'schedule': 300.0,  # Every 5 minutes (300 seconds)
    },
}

# Auto-discover tasks from the tasks folder
celery_app.autodiscover_tasks(['tasks'])
