#!/bin/bash
# Test script for domo-actors-zmq-example
# Runs all CI checks: formatting, linting, type checking, complexity analysis, and tests
# Uses uv for dependency management

set -e

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Check if uv is installed
if ! command -v uv &> /dev/null; then
    echo "Error: uv is not installed. Please install it first:"
    echo "  curl -LsSf https://astral.sh/uv/install.sh | sh"
    exit 1
fi

# Ensure .venv exists
if [ ! -d ".venv" ]; then
    echo "Virtual environment not found. Run ./scripts/setup.sh first."
    exit 1
fi

# Function to run checks
run_check() {
    uv run "$@"
}

echo "=========================================="
echo "DOMO ACTORS ZMQ BENCHMARK - TEST SUITE"
echo "=========================================="
echo ""

# 1. Format code with Black (auto-fix)
echo "1. Formatting code with Black..."
run_check black src tests
echo "[OK] Formatting applied"
echo ""

# 2. Lint with Ruff (auto-fix)
echo "2. Linting with Ruff (auto-fix)..."
run_check ruff check --fix src tests
echo "[OK] Linting completed"
echo ""

# 3. Type check with mypy
echo "3. Type checking with mypy..."
run_check mypy src
echo "[OK] Type checking completed"
echo ""

# 4. Complexity analysis
echo "4. Running complexity analysis..."
"$SCRIPT_DIR/analyze_complexity.sh"
echo ""

# 5. Run tests (if they exist)
echo "5. Running tests..."
if [ -d "tests" ] && [ -n "$(find tests -name 'test_*.py' 2>/dev/null)" ]; then
    run_check pytest tests -v "$@"
    echo "[OK] Tests passed"
else
    echo "[WARN] No tests found in tests/ directory"
    echo "   Create test files following the pattern: tests/test_*.py"
    echo "   See https://github.com/VaughnVernon/DomoActors-Py/tree/main/tests for examples"
fi
echo ""

echo "=========================================="
echo "CHECK SUMMARY"
echo "=========================================="
echo "All available checks completed!"
# echo ""
# echo "To fix issues:"
# echo "  Format code:  uv run black src tests"
# echo "  Fix linting:  uv run ruff check --fix src tests"
# echo "  View types:   uv run mypy src"
# echo "  Run tests:    uv run pytest tests -v"



