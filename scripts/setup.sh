#!/bin/bash
set -euo pipefail
IFS=$'\n\t'

echo "Setting up domo-actors-zmq-example project..."

# Check if uv is installed
if ! command -v uv &> /dev/null; then
    echo "Error: uv is not installed. Please install it first:"
    echo "  curl -LsSf https://astral.sh/uv/install.sh | sh"
    exit 1
fi

# Create virtual environment if it doesn't exist
if [ ! -d ".venv" ]; then
    echo "Creating virtual environment..."
    uv venv
fi

# Install dependencies
echo "Installing dependencies with uv..."
uv pip install -e .

echo "Installing dev dependencies..."
uv pip install -e '.[dev]'

echo "Setup complete!"
echo ""
echo "Activate the virtual environment with: source .venv/bin/activate"
echo ""
echo "Next steps:"
echo "  1. Run tests and checks: ./scripts/test.sh"
echo "  2. Run a single benchmark: ./scripts/run.sh"
echo "  3. Run full benchmark suite: ./scripts/benchmark.sh"
echo "  4. Analyze code complexity: ./scripts/analyze_complexity.sh"
echo "  5. Use process-compose: process-compose up"
