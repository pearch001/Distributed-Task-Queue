import os
from dotenv import load_dotenv

load_dotenv()

# Redis connection settings
REDIS_URL = os.getenv('REDIS_URL', 'redis://localhost:6379/0')
CELERY_BROKER_URL = os.getenv('CELERY_BROKER_URL', 'redis://localhost:6379/0')


class CeleryConfig:
    """Celery configuration class"""
    broker_url = CELERY_BROKER_URL
    result_backend = REDIS_URL
    task_serializer = 'json'
    result_serializer = 'json'
    accept_content = ['json']
    timezone = 'UTC'
    enable_utc = True
