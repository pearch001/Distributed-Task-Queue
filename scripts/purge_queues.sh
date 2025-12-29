#!/bin/bash

# Purge All Redis Queues Script
# Usage: ./scripts/purge_queues.sh [--force]

set -e

FORCE=${1}

echo "==================================="
echo "Purge All Redis Queues"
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

# Check current queue lengths
echo "Current queue status:"
echo "-----------------------------------"
echo -n "high_priority: "
redis-cli llen high_priority 2>/dev/null || echo "0"
echo -n "default: "
redis-cli llen default 2>/dev/null || echo "0"
echo -n "low_priority: "
redis-cli llen low_priority 2>/dev/null || echo "0"
echo ""

# Confirm before purging
if [ "$FORCE" != "--force" ]; then
    echo "⚠️  WARNING: This will delete all pending tasks from all queues!"
    echo ""
    read -p "Are you sure you want to continue? (yes/no): " -r
    echo ""
    if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
        echo "Aborted."
        exit 0
    fi
fi

echo "Purging queues..."

# Method 1: Using Celery (if worker is accessible)
if command -v celery &> /dev/null; then
    echo "Using Celery purge command..."
    celery -A celery_app purge -f 2>/dev/null || {
        echo "Note: Celery purge failed, falling back to Redis commands"
    }
fi

# Method 2: Direct Redis deletion
echo "Clearing Redis queues directly..."
redis-cli del high_priority > /dev/null 2>&1 || true
redis-cli del default > /dev/null 2>&1 || true
redis-cli del low_priority > /dev/null 2>&1 || true

# Clear unacked messages
redis-cli del unacked > /dev/null 2>&1 || true
redis-cli del unacked_index > /dev/null 2>&1 || true

echo ""
echo "Verifying queues are empty:"
echo "-----------------------------------"
echo -n "high_priority: "
redis-cli llen high_priority 2>/dev/null || echo "0"
echo -n "default: "
redis-cli llen default 2>/dev/null || echo "0"
echo -n "low_priority: "
redis-cli llen low_priority 2>/dev/null || echo "0"
echo ""

echo "✓ All queues purged successfully!"
echo ""
echo "Note: Task results in Redis backend are preserved."
echo "To clear results as well, run: redis-cli flushdb"
