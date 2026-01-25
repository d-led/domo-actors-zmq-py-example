#!/bin/bash
# ZMQ Publisher-Subscriber Benchmark Runner
#
# Usage:
#   ./scripts/run.sh [--profile|-p]
#
# Environment Variables (see configuration section below for full list):
#   PUBSUB_MESSAGE_BYTES       - Message size in bytes (default: 1024)
#   PUBSUB_MESSAGE_COUNT       - Total messages (default: 100000, 0=auto-tune)
#   PUBSUB_TRANSPORT           - Transport type: tcp or ipc (default: tcp)
#   PUBSUB_MEASURE_AFTER_COUNT - Progress logging interval (default: 10000)
#   PUBSUB_TIMEOUT_SECONDS     - Receive timeout (default: 30)
#   PUBSUB_ENABLE_WARMUP       - Enable warmup tuning (default: true)
#   PUBSUB_TARGET_SECONDS      - Target duration for auto-tuning (default: 10)
#   LOGGER_ENDPOINT            - Stats logger endpoint (default: tcp://127.0.0.1:5560)
#
# Examples:
#   # Standard run
#   ./scripts/run.sh
#
#   # With profiling
#   ./scripts/run.sh --profile
#
#   # Custom configuration
#   PUBSUB_MESSAGE_COUNT=500000 PUBSUB_MEASURE_AFTER_COUNT=50000 ./scripts/run.sh --profile
#
#   # Quick test run
#   PUBSUB_MESSAGE_COUNT=10000 ./scripts/run.sh
#
set -euo pipefail
IFS=$'\n\t'

# Get script directory for cleanup.sh
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Parse profiling flag
PROFILE=${PROFILE:-0}
if [ "${1:-}" = "--profile" ] || [ "${1:-}" = "-p" ]; then
    PROFILE=1
    shift
fi

# Ensure .venv exists
if [ ! -d ".venv" ]; then
    echo "Virtual environment not found. Run ./scripts/setup.sh first."
    exit 1
fi

# Create logs and profiles directories
mkdir -p logs
mkdir -p profiles

# ============================================================================
# Environment Variable Configuration
# ============================================================================
# All configurable environment variables with their defaults and descriptions:
#
# Core Benchmark Configuration:
#   PUBSUB_MESSAGE_BYTES       - Size of each message in bytes (default: 1024)
#                                Use smaller values for higher msg/s, larger for bandwidth tests
#   PUBSUB_MESSAGE_COUNT       - Total messages to send in actor phase (default: 100000)
#                                Set to 0 for auto-tuning based on warmup rate
#   PUBSUB_TRANSPORT           - ZMQ transport: "tcp" or "ipc" (default: tcp)
#                                Use "ipc" for local-only, potentially faster
#
# Performance Tuning:
#   PUBSUB_MEASURE_AFTER_COUNT - Log progress every N messages (default: 10000)
#                                 Lower values = more frequent logging, higher overhead
#   PUBSUB_TIMEOUT_SECONDS     - Timeout for receiving messages in seconds (default: 30)
#                                 Increase for slower systems or larger message counts
#   PUBSUB_BATCH_SIZE          - Messages per actor mailbox call (default: 1000)
#                                 Larger = fewer dispatches = higher throughput
#                                 Smaller = more responsive but more overhead
#   PUBSUB_RECV_STRATEGY       - Receive strategy (default: "poll")
#                                 "poll" = poll() then non-blocking recv() (two syscalls)
#                                 "recv_blocking" = blocking recv() (fastest, no polling)
#                                 "recv_timeout:10" = blocking recv() with 10ms timeout
#                                 "recv_timeout:50" = blocking recv() with 50ms timeout
#                                 "recv_timeout:100" = blocking recv() with 100ms timeout
#                                 Format: "mode" or "mode:timeout_ms"
#
# Warmup and Auto-tuning:
#   PUBSUB_ENABLE_WARMUP       - Enable warmup phase to tune benchmark (default: "true")
#                                Set to "false" to disable warmup and use exact counts
#   PUBSUB_TARGET_SECONDS      - Target duration for auto-tuned benchmarks (default: 10)
#                                Used when PUBSUB_MESSAGE_COUNT=0 or warmup enabled
#   PUBSUB_MEASURE_INTERVAL_SECONDS - Measurement interval for progress logging (default: 1)
#                                     Publisher default: 1, Subscriber default: 2
#   PUBSUB_WARMUP_COUNT        - Number of warmup messages to send (default: 100000)
#                                Only used in auto-baseline mode (PUBSUB_MESSAGE_COUNT=0)
#
# Logger Configuration:
#   LOGGER_ENDPOINT            - ZMQ endpoint for stats logger (default: tcp://127.0.0.1:5560)
#                                Change if port conflicts or using remote logger
#   STATS_DIR                  - Directory for stats CSV files (default: "stats")
#   PUBLISHER_STATS_FILE       - Filename for publisher stats CSV (default: "publisher_stats.csv")
#   RECEIVER_STATS_FILE        - Filename for subscriber stats CSV (default: "receiver_stats.csv")
#   LOGGER_BIND                - Alternative to LOGGER_ENDPOINT for logger bind address
#
# Profiling Examples:
#   # Small test run for quick profiling
#   PUBSUB_MESSAGE_COUNT=10000 PUBSUB_MEASURE_AFTER_COUNT=1000 ./scripts/run.sh --profile
#
#   # High-throughput profiling with larger batches
#   PUBSUB_MESSAGE_COUNT=500000 PUBSUB_MEASURE_AFTER_COUNT=50000 ./scripts/run.sh --profile
#
#   # Auto-tuned benchmark for 5 seconds
#   PUBSUB_MESSAGE_COUNT=0 PUBSUB_TARGET_SECONDS=5 ./scripts/run.sh --profile
#
# ============================================================================

# Default configuration
export PUBSUB_MESSAGE_BYTES=${PUBSUB_MESSAGE_BYTES:-1024}
export PUBSUB_MESSAGE_COUNT=${PUBSUB_MESSAGE_COUNT:-100000}
export PUBSUB_TRANSPORT=${PUBSUB_TRANSPORT:-tcp}
export PUBSUB_MEASURE_AFTER_COUNT=${PUBSUB_MEASURE_AFTER_COUNT:-10000}
export PUBSUB_TIMEOUT_SECONDS=${PUBSUB_TIMEOUT_SECONDS:-30}
export LOGGER_ENDPOINT=${LOGGER_ENDPOINT:-tcp://127.0.0.1:5560}

# Optional warmup/tuning configuration (with defaults if not set)
# Warmup uses actor phase rate to calculate baseline count for target duration
export PUBSUB_ENABLE_WARMUP=${PUBSUB_ENABLE_WARMUP:-true}
export PUBSUB_TARGET_SECONDS=${PUBSUB_TARGET_SECONDS:-15}
export PUBSUB_MEASURE_INTERVAL_SECONDS=${PUBSUB_MEASURE_INTERVAL_SECONDS:-}
export PUBSUB_WARMUP_COUNT=${PUBSUB_WARMUP_COUNT:-}

# Optional logger configuration (with defaults if not set)
export STATS_DIR=${STATS_DIR:-stats}
export PUBLISHER_STATS_FILE=${PUBLISHER_STATS_FILE:-}
export RECEIVER_STATS_FILE=${RECEIVER_STATS_FILE:-}
export LOGGER_BIND=${LOGGER_BIND:-}

send_logger_shutdown() {
    local endpoint="${LOGGER_ENDPOINT:-tcp://127.0.0.1:5560}"
    echo "Sending logger shutdown to $endpoint"
    .venv/bin/python - <<PY
import sys
import time
import zmq

endpoint = "${endpoint}"
ctx = zmq.Context.instance()
sock = ctx.socket(zmq.PUSH)
try:
    sock.setsockopt(zmq.LINGER, 1000)  # Wait up to 1s for message to send
    sock.connect(endpoint)
    time.sleep(0.1)  # Allow connection to establish
    sock.send_json({"role": "control", "command": "shutdown"})
    time.sleep(0.1)  # Allow message to send
except Exception as exc:
    sys.stderr.write(f"Failed to send shutdown to {endpoint}: {exc}\\n")
finally:
    sock.close()
    ctx.term()
PY
}

echo "Running ZMQ Publisher-Subscriber Benchmark"
echo "==========================================="
echo "Message bytes: $PUBSUB_MESSAGE_BYTES"
echo "Message count: $PUBSUB_MESSAGE_COUNT"
echo "Transport: $PUBSUB_TRANSPORT"
echo "Measure after: $PUBSUB_MEASURE_AFTER_COUNT"
echo "Timeout: ${PUBSUB_TIMEOUT_SECONDS}s"
echo "Logger endpoint: $LOGGER_ENDPOINT"
if [ -n "${PUBSUB_ENABLE_WARMUP:-}" ]; then
    echo "Warmup enabled: $PUBSUB_ENABLE_WARMUP"
fi
if [ -n "${PUBSUB_TARGET_SECONDS:-}" ]; then
    echo "Target duration: ${PUBSUB_TARGET_SECONDS}s"
fi
if [ "$PROFILE" = "1" ]; then
    echo "Profiling: ENABLED"
fi
echo "==========================================="
echo ""

# Activate virtual environment
source .venv/bin/activate

# Cleanup any leftover processes and ports from previous runs
echo "Cleaning up any leftover processes..."
"$SCRIPT_DIR/cleanup.sh" 2>/dev/null || {
    # Fallback cleanup if cleanup.sh fails
    pkill -9 -f "src/logger/main.py" 2>/dev/null || true
    pkill -9 -f "src/subscriber/main.py" 2>/dev/null || true
    pkill -9 -f "src/publisher/main.py" 2>/dev/null || true
    sleep 0.5
    
    # Clean up ports directly
    if command -v lsof >/dev/null 2>&1; then
        lsof -ti:5555 2>/dev/null | xargs kill -9 2>/dev/null || true
        lsof -ti:5556 2>/dev/null | xargs kill -9 2>/dev/null || true
        lsof -ti:5560 2>/dev/null | xargs kill -9 2>/dev/null || true
    fi
    sleep 0.5
}

# Clean up IPC files if they exist
if [ -S "/tmp/pubsub.ipc" ] || [ -S "/tmp/trigger.ipc" ]; then
    echo "Cleaning up IPC socket files..."
    rm -f /tmp/pubsub.ipc /tmp/trigger.ipc 2>/dev/null || true
    sleep 0.3
fi

# ============================================================================
# Signal Handling and Cleanup
# ============================================================================
# Flag to track if we've been interrupted
INTERRUPTED=0

# Cleanup function to kill all processes
cleanup_all_processes() {
    if [ $INTERRUPTED -eq 0 ]; then
        # Only print if not already interrupted (to avoid duplicate messages)
        echo ""
        echo "Cleaning up processes..."
    fi
    
    # Kill publisher if running
    if [ -n "${PUBLISHER_PID:-}" ] && kill -0 "${PUBLISHER_PID:-}" 2>/dev/null; then
        kill "${PUBLISHER_PID:-}" 2>/dev/null || true
        sleep 0.5
        if kill -0 "${PUBLISHER_PID:-}" 2>/dev/null; then
            kill -9 "${PUBLISHER_PID:-}" 2>/dev/null || true
        fi
        wait "${PUBLISHER_PID:-}" 2>/dev/null || true
    fi
    
    # Kill subscriber if running
    if [ -n "${SUBSCRIBER_PID:-}" ] && kill -0 "${SUBSCRIBER_PID:-}" 2>/dev/null; then
        kill "${SUBSCRIBER_PID:-}" 2>/dev/null || true
        sleep 0.5
        if kill -0 "${SUBSCRIBER_PID:-}" 2>/dev/null; then
            kill -9 "${SUBSCRIBER_PID:-}" 2>/dev/null || true
        fi
        wait "${SUBSCRIBER_PID:-}" 2>/dev/null || true
    fi
    
    # Logger cleanup
    if [ -n "${LOGGER_PID:-}" ] && kill -0 "${LOGGER_PID:-}" 2>/dev/null; then
        logger_shutdown_with_exit_handler || true
    fi
    
    # Final cleanup via cleanup.sh
    "$SCRIPT_DIR/cleanup.sh" 2>/dev/null || true
    
    # Clean up IPC files
    rm -f /tmp/pubsub.ipc /tmp/trigger.ipc 2>/dev/null || true
}

# Signal handler to set interrupt flag and cleanup
handle_interrupt() {
    INTERRUPTED=1
    echo ""
    echo "Interrupted (SIGINT/SIGTERM), cleaning up..."
    cleanup_all_processes
    exit 130  # Exit with SIGINT exit code
}

# Ensure cleanup runs on exit or interrupt
trap handle_interrupt INT TERM
trap cleanup_all_processes EXIT

# Function to check if publisher sockets are ready
# Must verify: 1) publisher process is running, 2) sockets are actually bound
check_publisher_ready() {
    local publisher_pid=$1
    local transport=${PUBSUB_TRANSPORT:-tcp}
    local max_wait=${2:-10}  # Default 10 seconds
    local wait_count=0
    local max_checks=$((max_wait * 10))  # Check every 0.1s
    
    while [ $wait_count -lt $max_checks ]; do
        # First check: publisher process must be running
        if ! kill -0 "$publisher_pid" 2>/dev/null; then
            echo "ERROR: Publisher process (PID $publisher_pid) died before binding sockets"
            return 1
        fi
        
        # Second check: sockets must be bound
        if [ "$transport" = "ipc" ]; then
            # Check if IPC files exist and are socket files
            if [ -S "/tmp/pubsub.ipc" ] && [ -S "/tmp/trigger.ipc" ]; then
                return 0
            fi
        else
            # For TCP, verify ports are listening AND owned by our publisher process
            if command -v lsof >/dev/null 2>&1; then
                # Check if ports are listening and owned by publisher process
                local pub_port=$(lsof -ti:5555 -a -p "$publisher_pid" 2>/dev/null)
                local trigger_port=$(lsof -ti:5556 -a -p "$publisher_pid" 2>/dev/null)
                if [ -n "$pub_port" ] && [ -n "$trigger_port" ]; then
                    return 0
                fi
            elif command -v netstat >/dev/null 2>&1; then
                # With netstat, we can't easily verify process ownership, so just check if listening
                if netstat -an 2>/dev/null | grep -q ":5555.*LISTEN" && \
                   netstat -an 2>/dev/null | grep -q ":5556.*LISTEN"; then
                    # Additional verification: try to connect
                    if .venv/bin/python - <<PY 2>/dev/null
import zmq
import sys
ctx = zmq.Context()
try:
    sock = ctx.socket(zmq.SUB)
    sock.setsockopt(zmq.SUBSCRIBE, b"")
    sock.setsockopt(zmq.RCVTIMEO, 100)
    sock.connect("tcp://127.0.0.1:5555")
    sock.close()
    sock2 = ctx.socket(zmq.PUSH)
    sock2.setsockopt(zmq.SNDTIMEO, 100)
    sock2.connect("tcp://127.0.0.1:5556")
    sock2.close()
    ctx.term()
    sys.exit(0)
except:
    try:
        ctx.term()
    except:
        pass
    sys.exit(1)
PY
                    then
                        return 0
                    fi
                fi
            else
                # Fallback: try to connect (will fail if not ready, succeed if ready)
                if .venv/bin/python - <<PY 2>/dev/null
import zmq
import sys
ctx = zmq.Context()
try:
    sock = ctx.socket(zmq.SUB)
    sock.setsockopt(zmq.SUBSCRIBE, b"")
    sock.setsockopt(zmq.RCVTIMEO, 100)
    sock.connect("tcp://127.0.0.1:5555")
    sock.close()
    sock2 = ctx.socket(zmq.PUSH)
    sock2.setsockopt(zmq.SNDTIMEO, 100)
    sock2.connect("tcp://127.0.0.1:5556")
    sock2.close()
    ctx.term()
    sys.exit(0)
except:
    try:
        ctx.term()
    except:
        pass
    sys.exit(1)
PY
                then
                    return 0
                fi
            fi
        fi
        sleep 0.1
        wait_count=$((wait_count + 1))
    done
    return 1
}

# Start logger in background (unless SKIP_LOGGER_START is set)
SKIP_LOGGER_START=${SKIP_LOGGER_START:-false}
if [ "$SKIP_LOGGER_START" != "true" ]; then
    echo "Starting logger..."
    if [ "$PROFILE" = "1" ]; then
        .venv/bin/python -m cProfile -o profiles/logger.prof src/logger/main.py &
        LOGGER_PID=$!
    else
        .venv/bin/python src/logger/main.py &
        LOGGER_PID=$!
    fi
    
    # Give logger time to bind socket
    # Note: Logger may fail to start (e.g., port in use), but we continue anyway
    # as stats logging is optional - the benchmark can run without it
    sleep 0.5
    if ! kill -0 "$LOGGER_PID" 2>/dev/null; then
        echo "WARNING: Logger (PID $LOGGER_PID) exited early - stats will not be logged"
        LOGGER_PID=""
    fi
else
    echo "Skipping logger startup (using external logger)"
    LOGGER_PID=""
fi

# Start publisher FIRST in background (it must bind sockets before subscriber connects)
echo "Starting publisher..."
if [ "$PROFILE" = "1" ]; then
    .venv/bin/python -m cProfile -o profiles/publisher.prof src/publisher/main.py &
    PUBLISHER_PID=$!
else
    .venv/bin/python src/publisher/main.py &
    PUBLISHER_PID=$!
fi

# Give publisher time to initialize actor system and start binding
sleep 1.0

# Wait for publisher to bind sockets before starting subscriber
echo "Waiting for publisher to bind sockets..."
if ! check_publisher_ready "$PUBLISHER_PID" 15; then
    echo "ERROR: Publisher failed to bind sockets within 15 seconds"
    if kill -0 "$PUBLISHER_PID" 2>/dev/null; then
        echo "Publisher process is still running but sockets not ready"
        # Try to get some output
        echo "Checking publisher status..."
    else
        echo "Publisher process died"
        wait "$PUBLISHER_PID" 2>/dev/null || true
    fi
    kill "$PUBLISHER_PID" 2>/dev/null || true
    exit 1
fi

# Double-check: publisher must still be running after binding
if ! kill -0 "$PUBLISHER_PID" 2>/dev/null; then
    echo "ERROR: Publisher process died after binding sockets"
    wait "$PUBLISHER_PID" 2>/dev/null || true
    exit 1
fi

echo "Publisher sockets ready and process running (PID: $PUBLISHER_PID)"

# Give publisher a moment to fully initialize after binding
sleep 0.3

# Final verification: publisher must still be running
if ! kill -0 "$PUBLISHER_PID" 2>/dev/null; then
    echo "ERROR: Publisher process died after binding sockets"
    wait "$PUBLISHER_PID" 2>/dev/null || true
    exit 1
fi

# Now start subscriber (publisher sockets are bound, so connection will succeed)
echo "Starting subscriber..."
if [ "$PROFILE" = "1" ]; then
    .venv/bin/python -m cProfile -o profiles/subscriber.prof src/subscriber/main.py &
    SUBSCRIBER_PID=$!
else
    .venv/bin/python src/subscriber/main.py &
    SUBSCRIBER_PID=$!
fi

# Give subscriber a moment to initialize
sleep 0.3

# Wait for publisher to complete (it runs until benchmark finishes)
# Check for interrupt during wait
PUBLISHER_EXIT=0
if [ $INTERRUPTED -eq 0 ]; then
    # Wait for publisher with timeout check
    timeout_seconds=${PUBSUB_TIMEOUT_SECONDS:-60}
    total_timeout=$((timeout_seconds * 3 + 20))  # 3x timeout + 20s buffer for baseline + warmup
    wait_count=0
    max_wait=$((total_timeout * 10))  # Check every 0.1s
    
    while [ $wait_count -lt $max_wait ] && [ $INTERRUPTED -eq 0 ]; do
        if ! kill -0 "$PUBLISHER_PID" 2>/dev/null; then
            # Process exited
            wait $PUBLISHER_PID 2>/dev/null || true
            PUBLISHER_EXIT=$?
            break
        fi
        sleep 0.1
        wait_count=$((wait_count + 1))
    done
    
    # If still running after timeout or interrupted, kill it
    if kill -0 "$PUBLISHER_PID" 2>/dev/null; then
        if [ $INTERRUPTED -eq 1 ]; then
            echo "Publisher interrupted, killing..."
        else
            echo "Publisher timeout after ${total_timeout}s, killing..."
        fi
        kill "$PUBLISHER_PID" 2>/dev/null || true
        sleep 1
        if kill -0 "$PUBLISHER_PID" 2>/dev/null; then
            kill -9 "$PUBLISHER_PID" 2>/dev/null || true
        fi
        wait $PUBLISHER_PID 2>/dev/null || true
        PUBLISHER_EXIT=$([ $INTERRUPTED -eq 1 ] && echo 130 || echo 1)
    fi
    echo "Publisher exited with: $PUBLISHER_EXIT"
else
    PUBLISHER_EXIT=130
fi

# Wait for subscriber (should already be done or will finish shortly)
# Use timeout to prevent indefinite hang
SUBSCRIBER_EXIT=0
if [ $INTERRUPTED -eq 0 ]; then
    timeout_seconds=${PUBSUB_TIMEOUT_SECONDS:-60}
    total_timeout=$((timeout_seconds * 2 + 10))  # 2x timeout + 10s buffer

    if kill -0 "$SUBSCRIBER_PID" 2>/dev/null; then
        # Process still running, wait with timeout
        wait_count=0
        max_wait=$((total_timeout * 10))  # Check every 0.1s
        
        while [ $wait_count -lt $max_wait ] && [ $INTERRUPTED -eq 0 ]; do
            if ! kill -0 "$SUBSCRIBER_PID" 2>/dev/null; then
                # Process exited
                wait $SUBSCRIBER_PID 2>/dev/null || true
                SUBSCRIBER_EXIT=$?
                break
            fi
            sleep 0.1
            wait_count=$((wait_count + 1))
        done
        
        # If still running after timeout or interrupted, kill it
        if kill -0 "$SUBSCRIBER_PID" 2>/dev/null; then
            if [ $INTERRUPTED -eq 1 ]; then
                echo "Subscriber interrupted, killing..."
            else
                echo "Subscriber timeout after ${total_timeout}s, killing..."
            fi
            kill "$SUBSCRIBER_PID" 2>/dev/null || true
            sleep 1
            if kill -0 "$SUBSCRIBER_PID" 2>/dev/null; then
                kill -9 "$SUBSCRIBER_PID" 2>/dev/null || true
            fi
            wait $SUBSCRIBER_PID 2>/dev/null || true
            SUBSCRIBER_EXIT=$([ $INTERRUPTED -eq 1 ] && echo 130 || echo 1)
        fi
    else
        # Process already exited
        wait $SUBSCRIBER_PID 2>/dev/null || true
        SUBSCRIBER_EXIT=$?
    fi
    echo "Subscriber exited with: $SUBSCRIBER_EXIT"
else
    SUBSCRIBER_EXIT=130
fi

# Run pure actor benchmark after baseline phase completes
# This measures pure actor overhead (no ZMQ) for comparison
# Skip if interrupted
if [ $INTERRUPTED -eq 0 ]; then
    echo ""
    echo "==========================================="
    echo "Running pure actor benchmark (no ZMQ overhead)..."
    echo "==========================================="
    # Use the same message count as the ZMQ benchmark for fair comparison
    # The pure actor will use PUBSUB_MESSAGE_COUNT from environment
    .venv/bin/python src/pure_actor/main.py
    PURE_ACTOR_EXIT=$?
    echo "Pure actor exited with: $PURE_ACTOR_EXIT"
else
    PURE_ACTOR_EXIT=130
fi

# Request graceful shutdown of logger via control message (only if we started it)
logger_shutdown_with_exit_handler() {
    if [ -n "${LOGGER_PID:-}" ] && kill -0 "${LOGGER_PID:-}" 2>/dev/null; then
        if [ $INTERRUPTED -eq 0 ]; then
            echo "Requesting logger shutdown..."
        fi
        send_logger_shutdown
        # Give logger time to receive and process shutdown
        sleep 1.0
        
        # Try graceful kill first
        if kill -0 "${LOGGER_PID:-}" 2>/dev/null; then
            kill "${LOGGER_PID:-}" 2>/dev/null || true
            # Wait up to 2 seconds for graceful shutdown
            logger_wait_count=0
            while [ $logger_wait_count -lt 20 ] && kill -0 "${LOGGER_PID:-}" 2>/dev/null; do
                sleep 0.1
                logger_wait_count=$((logger_wait_count + 1))
            done
            # Force kill if still running
            if kill -0 "${LOGGER_PID:-}" 2>/dev/null; then
                kill -9 "${LOGGER_PID:-}" 2>/dev/null || true
            fi
        fi
        wait "${LOGGER_PID:-}" 2>/dev/null || true
        LOGGER_EXIT=$?
        return $LOGGER_EXIT
    else
        LOGGER_EXIT=0
        return 0
    fi
}

# Request graceful shutdown of logger (only if we started it and not interrupted)
if [ -n "${LOGGER_PID:-}" ] && [ $INTERRUPTED -eq 0 ]; then
    logger_shutdown_with_exit_handler
    LOGGER_EXIT=$?
else
    LOGGER_EXIT=0
fi

echo ""
echo "==========================================="
if [ $INTERRUPTED -eq 1 ]; then
    echo "Benchmark interrupted"
else
    echo "Benchmark complete"
fi
if [ -n "${LOGGER_PID:-}" ]; then
    echo "Logger exit code: $LOGGER_EXIT"
fi
echo "Subscriber exit code: $SUBSCRIBER_EXIT"
echo "Publisher exit code: $PUBLISHER_EXIT"
echo "Pure actor exit code: $PURE_ACTOR_EXIT"
echo "Stats written to:"
echo "  - stats/publisher_stats.csv"
echo "  - stats/receiver_stats.csv"
echo "  - stats/pure_actor_stats.csv"
if [ "$PROFILE" = "1" ]; then
    echo ""
    echo "Profiling data written to:"
    echo "  - profiles/logger.prof"
    echo "  - profiles/subscriber.prof"
    echo "  - profiles/publisher.prof"
    echo ""
    echo "To view profiles, run:"
    echo "  snakeviz profiles/subscriber.prof"
    echo "  snakeviz profiles/publisher.prof"
    echo ""
    echo "Or use py-spy for real-time profiling:"
    echo "  py-spy record -o profiles/subscriber.svg --pid <PID>"
fi
echo "==========================================="

# Exit with appropriate code
if [ $INTERRUPTED -eq 1 ]; then
    exit 130
else
    exit 0
fi
