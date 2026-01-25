#!/bin/bash
# ZMQ Publisher-Subscriber Benchmark Suite
#
# Runs multiple benchmark configurations in sequence by calling run.sh
# with different environment variables for each configuration.
#
set -euo pipefail
IFS=$'\n\t'

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Ensure .venv exists
if [ ! -d ".venv" ]; then
    echo "Virtual environment not found. Run ./scripts/setup.sh first."
    exit 1
fi

# Create results directory for reference
RESULTS_DIR="logs/benchmark_results_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RESULTS_DIR"

echo "=================================="
echo "ZMQ BENCHMARK SUITE"
echo "=================================="
echo "Results will be saved to: $RESULTS_DIR"
echo "Stats will accumulate in:"
echo "  - stats/publisher_stats.csv"
echo "  - stats/receiver_stats.csv"
echo "  - stats/pure_actor_stats.csv"
echo ""

# Default configuration
export PUBSUB_TRANSPORT=${PUBSUB_TRANSPORT:-tcp}
export PUBSUB_TIMEOUT_SECONDS=${PUBSUB_TIMEOUT_SECONDS:-60}
export LOGGER_ENDPOINT=${LOGGER_ENDPOINT:-tcp://127.0.0.1:5560}
export PUBSUB_ENABLE_WARMUP=${PUBSUB_ENABLE_WARMUP:-true}
export PUBSUB_TARGET_SECONDS=${PUBSUB_TARGET_SECONDS:-10}
export PUBSUB_MEASURE_INTERVAL_SECONDS=${PUBSUB_MEASURE_INTERVAL_SECONDS:-1}


# Cleanup function - just clean up ZMQ ports
cleanup_all() {
    echo ""
    echo "=================================="
    echo "CLEANUP: Cleaning up ZMQ ports..."
    echo "=================================="
    "$SCRIPT_DIR/cleanup.sh"
    echo "Cleanup complete"
}

# Flag to track if we've been interrupted
INTERRUPTED=0

# Signal handler to set interrupt flag
handle_interrupt() {
    INTERRUPTED=1
    cleanup_all
    exit 130  # Exit with SIGINT exit code
}

# Ensure cleanup runs on exit or interrupt
trap handle_interrupt INT TERM
trap cleanup_all EXIT

# Function to run a single benchmark by calling run.sh
run_single_benchmark() {
    # Check if we've been interrupted
    if [ $INTERRUPTED -eq 1 ]; then
        echo "Benchmark interrupted, exiting..."
        exit 130
    fi
    local message_bytes=$1
    local message_count=$2
    local measure_after=$3
    local transport=$4
    local batch_size=${5:-1000}  # Default batch size if not provided
    local recv_strategy=${6:-poll}  # Default receive strategy: poll
    
    echo ""
    echo "=================================="
    echo "Running benchmark:"
    echo "  Message size: $message_bytes bytes"
    echo "  Message count: $message_count"
    echo "  Measure after: $measure_after"
    echo "  Transport: $transport"
    echo "  Batch size: $batch_size"
    echo "  Receive strategy: $recv_strategy"
    echo "=================================="
    
    # Set environment variables and call run.sh directly
    # Each run.sh will start its own logger - stats accumulate in CSV files
    set +e
    PUBSUB_MESSAGE_BYTES=$message_bytes \
    PUBSUB_MESSAGE_COUNT=$message_count \
    PUBSUB_MEASURE_AFTER_COUNT=$measure_after \
    PUBSUB_TRANSPORT=$transport \
    PUBSUB_BATCH_SIZE=$batch_size \
    PUBSUB_RECV_STRATEGY=$recv_strategy \
    PUBSUB_TIMEOUT_SECONDS=${PUBSUB_TIMEOUT_SECONDS:-60} \
    PUBSUB_ENABLE_WARMUP=${PUBSUB_ENABLE_WARMUP:-true} \
    PUBSUB_TARGET_SECONDS=${PUBSUB_TARGET_SECONDS:-10} \
    PUBSUB_MEASURE_INTERVAL_SECONDS=${PUBSUB_MEASURE_INTERVAL_SECONDS:-1} \
        "$SCRIPT_DIR/run.sh"
    local exit_code=$?
    set -e
    
    # Exit code 130 means SIGINT (Ctrl-C) - treat as interrupt
    if [ $exit_code -eq 130 ]; then
        echo "Benchmark interrupted by Ctrl-C, exiting..."
        INTERRUPTED=1
        exit 130
    fi
    
    if [ $exit_code -ne 0 ]; then
        echo "Warning: Benchmark exited with code $exit_code"
    fi
    
    # Check if we've been interrupted
    if [ $INTERRUPTED -eq 1 ]; then
        echo "Benchmark interrupted, exiting..."
        exit 130
    fi
    
    # Brief pause between benchmarks to ensure clean state
    sleep 0.5
}

# Benchmark configurations
# Format: message_bytes message_count measure_after transport [batch_size] [recv_strategy]
# Warmup will automatically tune message counts to run for ~10 seconds
#
# Priority order (as requested):
# 1. Message size (main) - varied message sizes to test bandwidth vs latency
# 2. Receive pattern (second) - different receive strategies
# 3. IPC/TCP (third) - transport type comparison
#
# Receive strategies to test:
#   - "poll" = poll() then non-blocking recv() (two syscalls)
#   - "recv_blocking" = blocking recv() (fastest, no polling)
#   - "recv_timeout:10" = blocking recv() with 10ms timeout
#   - "recv_timeout:50" = blocking recv() with 50ms timeout
#   - "recv_timeout:100" = blocking recv() with 100ms timeout
#
# Batch size: Use 1000 as default (good balance), test 1 and 1000 for key configs

# Message sizes to test (in bytes)
MESSAGE_SIZES=(100 1000 10000 100000 1000000 10000000)

# Receive strategies to test
RECV_STRATEGIES=("poll" "recv_blocking" "recv_timeout:10" "recv_timeout:50" "recv_timeout:100")

# Transports to test
TRANSPORTS=("tcp" "ipc")

# Function to run benchmarks for a message size with all receive patterns and transports
run_benchmark_for_message_size() {
    local message_bytes=$1
    local message_count=$2
    local measure_after=$3
    local batch_size=${4:-1000}  # Default batch size
    
    echo ""
    echo "=================================="
    echo "Testing ${message_bytes} byte messages"
    echo "  Batch size: $batch_size"
    echo "=================================="
    
    for transport in "${TRANSPORTS[@]}"; do
        for recv_strategy in "${RECV_STRATEGIES[@]}"; do
            run_single_benchmark "$message_bytes" "$message_count" "$measure_after" "$transport" "$batch_size" "$recv_strategy"
        done
    done
}

# Benchmark configurations - prioritized by message size, receive pattern, transport
# Message counts and measure_after are tuned per message size for reasonable test duration

# 100 bytes - small messages, high message rate (batch size variations: 10, 100, 1000, 10000)
run_benchmark_for_message_size 100 20000000 1000000 10
run_benchmark_for_message_size 100 20000000 1000000 100
run_benchmark_for_message_size 100 20000000 1000000 1000
run_benchmark_for_message_size 100 20000000 1000000 10000
run_benchmark_for_message_size 100 20000000 1000000 100000

# 1KB - typical small message size (batch size variations: 10, 100, 1000)
run_benchmark_for_message_size 1000 7000000 500000 10
run_benchmark_for_message_size 1000 7000000 500000 100
run_benchmark_for_message_size 1000 7000000 500000 1000
run_benchmark_for_message_size 1000 7000000 500000 10000

# 10KB - medium messages (batch size variations: 1, 10, 100)
run_benchmark_for_message_size 10000 1000000 50000 1
run_benchmark_for_message_size 10000 1000000 50000 10
run_benchmark_for_message_size 10000 1000000 50000 100
run_benchmark_for_message_size 10000 1000000 50000 1000
run_benchmark_for_message_size 10000 1000000 50000 10000

# 100KB - large messages (batch size variations: 1, 10, 100)
run_benchmark_for_message_size 100000 100000 5000 1
run_benchmark_for_message_size 100000 100000 5000 10
run_benchmark_for_message_size 100000 100000 5000 100
run_benchmark_for_message_size 100000 100000 5000 1000

# 1MB - very large messages (batch size variations: 1, 10)
run_benchmark_for_message_size 1000000 10000 500 1
run_benchmark_for_message_size 1000000 10000 500 10
run_benchmark_for_message_size 1000000 10000 500 100
run_benchmark_for_message_size 1000000 10000 500 1000

# 10MB - extremely large messages (minimal test - just key strategies, batch sizes: 1, 10)
echo ""
echo "=================================="
echo "Testing 10MB messages (key strategies only)"
echo "=================================="
for transport in "${TRANSPORTS[@]}"; do
    run_single_benchmark 10000000 1000 50 "$transport" 1000 "poll"
    run_single_benchmark 10000000 1000 50 "$transport" 1000 "recv_blocking"
    run_single_benchmark 10000000 1000 50 "$transport" 1000 "recv_timeout:10"
    # some more
    run_single_benchmark 10000000 1000 50 "$transport" 1 "poll"
    run_single_benchmark 10000000 1000 50 "$transport" 1 "recv_blocking"
    run_single_benchmark 10000000 1000 50 "$transport" 1 "recv_timeout:10"
    run_single_benchmark 10000000 1000 50 "$transport" 10 "poll"
    run_single_benchmark 10000000 1000 50 "$transport" 10 "recv_blocking"
    run_single_benchmark 10000000 1000 50 "$transport" 10 "recv_timeout:10"

    run_single_benchmark 10000000 1000 50 "$transport" 100 "poll"
    run_single_benchmark 10000000 1000 50 "$transport" 100 "recv_blocking"
    run_single_benchmark 10000000 1000 50 "$transport" 100 "recv_timeout:10"
done

echo ""
echo "=================================="
echo "BENCHMARK SUITE COMPLETE"
echo "=================================="
echo "Results directory: $RESULTS_DIR"
echo "Stats written to:"
echo "  - stats/publisher_stats.csv"
echo "  - stats/receiver_stats.csv"
echo "  - stats/pure_actor_stats.csv"
echo ""
echo "To view stats, run: ./scripts/read_stats.sh"

# Cleanup will be handled by trap on exit
