#!/bin/bash

# Start Celery Worker Script
# Usage: ./scripts/start_worker.sh [concurrency]

set -e

# Default concurrency
CONCURRENCY=${1:-4}

echo "==================================="
echo "Starting Celery Worker"
echo "==================================="
echo "Concurrency: $CONCURRENCY"
echo "Queues: high_priority,default,low_priority"
echo ""

# Check if Redis is running
echo "Checking Redis connection..."
redis-cli -h localhost ping > /dev/null 2>&1 || {
    echo "Error: Redis is not running!"
    echo "Please start Redis with: redis-server"
    exit 1
}
echo "✓ Redis is running"
echo ""

# Start worker with all queues and priority
echo "Starting Celery worker..."
celery -A celery_app worker \
    --loglevel=info \
    --concurrency=$CONCURRENCY \
    --queues=high_priority,default,low_priority \
    --max-tasks-per-child=1000 \
    --time-limit=600 \
    --soft-time-limit=300
