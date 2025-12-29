#!/bin/bash

# Run Tests Script
# Usage: ./scripts/run_tests.sh [coverage|watch|specific]

set -e

TEST_MODE=${1:-all}

echo "==================================="
echo "Running Tests"
echo "==================================="
echo ""

# Check if pytest is installed
if ! command -v pytest &> /dev/null; then
    echo "Error: pytest is not installed!"
    echo "Please install with: pip install -r requirements.txt"
    exit 1
fi

case $TEST_MODE in
    coverage)
        echo "Running tests with coverage report..."
        pytest tests/ -v --cov=tasks --cov=api --cov=monitoring \
            --cov-report=html --cov-report=term-missing
        echo ""
        echo "✓ Coverage report generated in htmlcov/index.html"
        ;;

    watch)
        echo "Running tests in watch mode..."
        echo "Tests will re-run on file changes"
        pytest-watch tests/ -v
        ;;

    specific)
        TEST_FILE=${2:-tests/test_tasks.py}
        echo "Running specific tests: $TEST_FILE"
        pytest $TEST_FILE -v
        ;;

    fast)
        echo "Running fast tests (no integration)..."
        pytest tests/ -v -m "not integration"
        ;;

    failed)
        echo "Re-running failed tests..."
        pytest tests/ -v --lf
        ;;

    *)
        echo "Running all tests..."
        pytest tests/ -v
        ;;
esac

echo ""
echo "==================================="
echo "Test Options"
echo "==================================="
echo "All tests:       ./scripts/run_tests.sh"
echo "With coverage:   ./scripts/run_tests.sh coverage"
echo "Watch mode:      ./scripts/run_tests.sh watch"
echo "Specific file:   ./scripts/run_tests.sh specific tests/test_tasks.py"
echo "Fast tests:      ./scripts/run_tests.sh fast"
echo "Failed only:     ./scripts/run_tests.sh failed"
