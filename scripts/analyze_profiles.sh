#!/bin/bash
set -euo pipefail

# Script to analyze profiling data from run.sh --profile

PROFILES_DIR="profiles"

if [ ! -d "$PROFILES_DIR" ]; then
    echo "Error: profiles directory not found. Run with --profile first."
    exit 1
fi

echo "Analyzing profiling data..."
echo "=========================="
echo ""

# Check if snakeviz is available
if command -v snakeviz &> /dev/null; then
    echo "Snakeviz is available. You can view profiles with:"
    echo "  snakeviz $PROFILES_DIR/subscriber.prof"
    echo "  snakeviz $PROFILES_DIR/publisher.prof"
    echo ""
fi

# Use Python's pstats to show top functions
for prof_file in "$PROFILES_DIR"/*.prof; do
    if [ -f "$prof_file" ]; then
        name=$(basename "$prof_file" .prof)
        echo "=== Top 20 functions for $name ==="
        python3 -m pstats "$prof_file" <<EOF
sort cumulative
stats 20
EOF
        echo ""
    fi
done

echo "For interactive analysis, run:"
echo "  python3 -m pstats profiles/subscriber.prof"
echo "  python3 -m pstats profiles/publisher.prof"
