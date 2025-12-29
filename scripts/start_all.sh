#!/bin/bash

# Start All Services with Docker Compose
# Usage: ./scripts/start_all.sh [build|rebuild|scale]

set -e

ACTION=${1:-up}

echo "==================================="
echo "Starting Distributed Task Queue"
echo "==================================="
echo ""

# Check if .env file exists
if [ ! -f .env ]; then
    echo "⚠️  .env file not found!"
    echo "Creating .env from .env.example..."
    cp .env.example .env
    echo "✓ .env file created"
    echo ""
fi

case $ACTION in
    build)
        echo "Building and starting services..."
        docker-compose up -d --build
        ;;
    rebuild)
        echo "Rebuilding from scratch..."
        docker-compose down -v
        docker-compose build --no-cache
        docker-compose up -d
        ;;
    scale)
        WORKER_COUNT=${2:-3}
        echo "Scaling workers to $WORKER_COUNT instances..."
        docker-compose up -d --scale worker=$WORKER_COUNT
        ;;
    down)
        echo "Stopping all services..."
        docker-compose down
        exit 0
        ;;
    logs)
        echo "Showing logs..."
        docker-compose logs -f
        exit 0
        ;;
    *)
        echo "Starting services..."
        docker-compose up -d
        ;;
esac

echo ""
echo "Waiting for services to be ready..."
sleep 5

# Check service status
echo ""
echo "==================================="
echo "Service Status"
echo "==================================="
docker-compose ps

echo ""
echo "==================================="
echo "Services Available"
echo "==================================="
echo "✓ API:          http://localhost:8000"
echo "✓ API Docs:     http://localhost:8000/docs"
echo "✓ Flower:       http://localhost:5555"
echo "✓ Redis:        localhost:6379"
echo ""
echo "==================================="
echo "Useful Commands"
echo "==================================="
echo "View logs:           docker-compose logs -f"
echo "View worker logs:    docker-compose logs -f worker"
echo "Stop all services:   docker-compose down"
echo "Restart worker:      docker-compose restart worker"
echo "Scale workers:       docker-compose up -d --scale worker=3"
echo "Check status:        docker-compose ps"
echo ""
echo "✓ All services started successfully!"
