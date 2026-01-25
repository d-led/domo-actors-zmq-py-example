#!/bin/bash
# Shell script wrapper for complexity analysis tool
#
# Usage:
#   ./scripts/analyze_complexity.sh [directory]
#
# If no directory is provided, defaults to src/

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ANALYZE_SCRIPT="$SCRIPT_DIR/analyze_complexity.py"

cd "$PROJECT_ROOT"

# Ensure .venv exists
if [ ! -d ".venv" ]; then
    echo "Virtual environment not found. Run ./scripts/setup.sh first."
    exit 1
fi

# Default to src/ if no argument provided
if [[ $# -eq 0 ]]; then
    # Analyze source code
    echo "Analyzing source code..."
    uv run python "$ANALYZE_SCRIPT" "$PROJECT_ROOT/src" || exit $?
    echo ""
    echo "=================================================================================="
    echo "DEAD CODE DETECTION (vulture)"
    echo "=================================================================================="
    echo "Checking source code..."
    if uv run vulture "$PROJECT_ROOT/src" --min-confidence 80 2>/dev/null; then
        echo "✓ No dead code found in source"
    else
        echo "Note: Some potential dead code detected (review output above)"
    fi
    exit 0
else
    TARGET_DIR="${1}"
fi

# Convert to absolute path if relative
if [[ ! "$TARGET_DIR" = /* ]]; then
    TARGET_DIR="$PROJECT_ROOT/$TARGET_DIR"
fi

# Check if Python script exists
if [[ ! -f "$ANALYZE_SCRIPT" ]]; then
    echo "Error: Analysis script not found at $ANALYZE_SCRIPT" >&2
    exit 1
fi

# Check if target directory exists
if [[ ! -d "$TARGET_DIR" ]]; then
    echo "Error: Target directory not found: $TARGET_DIR" >&2
    exit 1
fi

# Run the analysis script
uv run python "$ANALYZE_SCRIPT" "$TARGET_DIR"

