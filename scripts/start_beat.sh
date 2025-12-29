#!/bin/bash

# Start Celery Beat Scheduler Script
# Usage: ./scripts/start_beat.sh

set -e

echo "==================================="
echo "Starting Celery Beat Scheduler"
echo "==================================="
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

# Start beat scheduler with RedBeat
echo "Starting Celery Beat with RedBeat scheduler..."
celery -A celery_app beat \
    --loglevel=info \
    --scheduler redbeat.RedBeatScheduler

echo ""
echo "Note: Make sure at least one worker is running to execute scheduled tasks!"
