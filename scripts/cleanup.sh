#!/bin/bash
set -euo pipefail

# Clean up lingering ZMQ processes on both macOS and Linux
# Targets ports: 5555 (PUB), 5556 (PULL/PUSH trigger), 5560 (logger PULL)
# Also kills processes by name pattern (subscriber connects, doesn't listen)

cleanup_processes_by_name() {
    echo "Killing ZMQ processes by name pattern..."
    local patterns=("src/subscriber/main.py" "src/publisher/main.py" "src/logger/main.py")
    
    for pattern in "${patterns[@]}"; do
        local pids
        # Find PIDs matching the pattern
        if command -v pgrep &>/dev/null; then
            pids=$(pgrep -f "$pattern" 2>/dev/null || true)
        else
            # Fallback to ps + grep
            pids=$(ps aux 2>/dev/null | grep -E "$pattern" | grep -v grep | awk '{print $2}' || true)
        fi
        
        if [ -n "$pids" ]; then
            echo "  Found PIDs for $pattern: $pids"
            echo "$pids" | xargs kill -9 2>/dev/null || true
            echo "  Killed processes matching $pattern"
        fi
    done
}

cleanup_zmq_ports() {
    local ports=(5555 5556 5560)
    
    for port in "${ports[@]}"; do
        echo "Checking for processes on port $port..."
        
        # Try lsof first (works on both macOS and Linux)
        if command -v lsof &>/dev/null; then
            local pids
            # Check both LISTEN and ESTABLISHED connections
            pids=$(lsof -i ":$port" 2>/dev/null | awk '{print $2}' | sort -u | tail -n +2 || true)
            if [ -n "$pids" ]; then
                echo "  Found PIDs: $pids"
                echo "$pids" | xargs kill -9 2>/dev/null || true
                echo "  Killed processes on port $port"
            fi
        # Fallback to netstat (Linux alternative if lsof not available)
        elif command -v netstat &>/dev/null; then
            local pids
            pids=$(netstat -tlnp 2>/dev/null | grep ":$port " | awk '{print $NF}' | cut -d'/' -f1 | sort -u || true)
            if [ -n "$pids" ]; then
                echo "  Found PIDs: $pids"
                echo "$pids" | xargs kill -9 2>/dev/null || true
                echo "  Killed processes on port $port"
            fi
        # Fallback to ss (modern Linux)
        elif command -v ss &>/dev/null; then
            local pids
            pids=$(ss -tlnp 2>/dev/null | grep ":$port " | awk '{print $NF}' | grep -oP '\d+' | sort -u || true)
            if [ -n "$pids" ]; then
                echo "  Found PIDs: $pids"
                echo "$pids" | xargs kill -9 2>/dev/null || true
                echo "  Killed processes on port $port"
            fi
        else
            echo "  Warning: lsof, netstat, and ss not found. Cannot clean port $port"
        fi
    done
}

# First kill processes by name (catches subscribers that connect, not listen)
cleanup_processes_by_name

# Then clean up ports (catches any remaining processes)
cleanup_zmq_ports
    
# Brief sleep to allow ports to fully release
sleep 1
echo "ZMQ cleanup complete"
