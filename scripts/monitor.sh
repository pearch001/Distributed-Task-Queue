#!/bin/bash

# Monitor Celery Workers and Queues
# Usage: ./scripts/monitor.sh [interval]

set -e

INTERVAL=${1:-2}

echo "==================================="
echo "Celery Monitoring Dashboard"
echo "==================================="
echo "Refresh interval: ${INTERVAL}s"
echo "Press Ctrl+C to exit"
echo ""

# Function to display monitoring info
monitor_status() {
    clear
    echo "==================================="
    echo "Celery Worker & Queue Monitor"
    echo "Updated: $(date '+%Y-%m-%d %H:%M:%S')"
    echo "==================================="
    echo ""

    # Worker information
    echo "📊 WORKER STATUS"
    echo "-----------------------------------"
    if command -v celery &> /dev/null; then
        celery -A celery_app inspect active 2>/dev/null | head -20 || echo "No workers available"
    else
        echo "Celery not found in PATH"
    fi
    echo ""

    # Queue lengths
    echo "📦 QUEUE LENGTHS"
    echo "-----------------------------------"
    if redis-cli ping > /dev/null 2>&1; then
        echo -n "high_priority:  "
        redis-cli llen high_priority 2>/dev/null || echo "0"
        echo -n "default:        "
        redis-cli llen default 2>/dev/null || echo "0"
        echo -n "low_priority:   "
        redis-cli llen low_priority 2>/dev/null || echo "0"
    else
        echo "Redis not available"
    fi
    echo ""

    # Registered tasks
    echo "📋 REGISTERED TASKS"
    echo "-----------------------------------"
    if command -v celery &> /dev/null; then
        celery -A celery_app inspect registered 2>/dev/null | grep -o "'tasks\.[^']*'" | sort | uniq || echo "No tasks registered"
    fi
    echo ""

    # Stats
    echo "📈 WORKER STATS"
    echo "-----------------------------------"
    if command -v celery &> /dev/null; then
        celery -A celery_app inspect stats 2>/dev/null | grep -E "(total|pool)" | head -10 || echo "No stats available"
    fi
    echo ""

    echo "Press Ctrl+C to exit"
}

# Monitor loop
while true; do
    monitor_status
    sleep $INTERVAL
done
