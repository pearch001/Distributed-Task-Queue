import time
from celery_app import celery_app


@celery_app.task
def add(x, y):
    """Returns the sum of two numbers"""
    return x + y


@celery_app.task
def send_email(recipient, subject, body):
    """Simulates sending an email with a 3 second delay"""
    time.sleep(3)
    return f"Email sent to {recipient} with subject: {subject}"


@celery_app.task
def process_data(data_id):
    """Simulates data processing with a 5 second delay"""
    time.sleep(5)
    return f"Data processing completed for ID: {data_id}"
