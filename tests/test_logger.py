"""Test the logger to ensure it receives messages and writes them to CSV."""

import csv
import os
import subprocess
import tempfile
import time

import zmq


def test_logger_receives_and_writes_to_csv():
    """Test that logger receives messages via ZMQ and writes them to CSV files."""
    # Create temporary directory for stats
    with tempfile.TemporaryDirectory() as tmpdir:
        stats_dir = os.path.join(tmpdir, "stats")
        os.makedirs(stats_dir, exist_ok=True)

        # Set environment variables
        # Use IPC instead of TCP to avoid macOS permission issues
        # Use socket file in project root to avoid sandbox restrictions
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        ipc_socket = os.path.join(project_root, f"test_logger_{os.getpid()}.ipc")
        env = os.environ.copy()
        env["STATS_DIR"] = stats_dir
        env["LOGGER_ENDPOINT"] = f"ipc://{ipc_socket}"
        env["LOGGER_BIND"] = f"ipc://{ipc_socket}"
        env["PUBLISHER_STATS_FILE"] = "publisher_stats.csv"
        env["RECEIVER_STATS_FILE"] = "receiver_stats.csv"

        # Start logger as subprocess
        # Get the project root directory (parent of tests directory)
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        logger_script = os.path.join(project_root, "src", "logger", "main.py")

        logger_process = subprocess.Popen(
            [os.path.join(project_root, ".venv", "bin", "python"), logger_script],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=project_root,
        )

        ctx = None
        push = None
        try:
            # Give logger time to start and bind socket
            time.sleep(0.5)

            # Check if logger process is still running
            if logger_process.poll() is not None:
                stdout, stderr = logger_process.communicate()
                raise AssertionError(
                    f"Logger process exited early. Return code: {logger_process.returncode}\n"
                    f"STDOUT: {stdout.decode() if stdout else 'None'}\n"
                    f"STDERR: {stderr.decode() if stderr else 'None'}"
                )

            # Connect to logger and send test messages
            ctx = zmq.Context()
            push = ctx.socket(zmq.PUSH)
            push.setsockopt(zmq.LINGER, 1000)
            push.connect(f"ipc://{ipc_socket}")
            time.sleep(0.2)  # Allow connection to establish

            # Send publisher stats message
            publisher_msg = {
                "role": "publisher",
                "pid": 12345,
                "phase": "actor",
                "start_iso": "2024-01-01T00:00:00.000000000+00:00",
                "end_iso": "2024-01-01T00:00:01.000000000+00:00",
                "message_bytes": 1024,
                "total_messages": 1000,
                "transport": "tcp",
                "measure_after": 100,
                "iteration_count": 1000,
                "total_iterations": 1000,
                "msg_per_sec": 1000.0,
                "gb_per_sec": 0.000953674,
                "status": "ok",
                "comment": "",
            }
            push.send_json(publisher_msg)

            # Send subscriber stats message
            subscriber_msg = {
                "role": "subscriber",
                "pid": 12346,
                "phase": "actor",
                "start_iso": "2024-01-01T00:00:00.000000000+00:00",
                "end_iso": "2024-01-01T00:00:01.000000000+00:00",
                "message_bytes": 1024,
                "total_messages": 1000,
                "transport": "tcp",
                "measure_after": 100,
                "iteration_count": 1000,
                "total_iterations": 1000,
                "msg_per_sec": 1000.0,
                "gb_per_sec": 0.000953674,
                "status": "ok",
                "comment": "",
            }
            push.send_json(subscriber_msg)

            # Give logger time to process messages (flush to ensure delivery)
            push.setsockopt(zmq.LINGER, 1000)
            time.sleep(0.8)  # Increased wait time to ensure messages are processed

            # Send shutdown command
            shutdown_msg = {"role": "control", "command": "shutdown"}
            push.send_json(shutdown_msg)
            time.sleep(0.2)  # Give shutdown message time to be sent

            # Wait for logger to process shutdown (max 2s timeout)
            try:
                logger_process.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                logger_process.terminate()
                logger_process.wait(timeout=0.5)
                raise AssertionError("Logger did not shut down within 1s")

            # Verify CSV files were created and contain the messages
            publisher_csv = os.path.join(stats_dir, "publisher_stats.csv")
            subscriber_csv = os.path.join(stats_dir, "receiver_stats.csv")

            assert os.path.exists(publisher_csv), "Publisher CSV file should exist"
            assert os.path.exists(subscriber_csv), "Subscriber CSV file should exist"

            # Read and verify publisher CSV
            with open(publisher_csv, newline="") as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                assert len(rows) == 1, f"Expected 1 row in publisher CSV, got {len(rows)}"
                assert rows[0]["role"] == "publisher"
                assert rows[0]["pid"] == "12345"
                assert rows[0]["phase"] == "actor"

            # Read and verify subscriber CSV
            with open(subscriber_csv, newline="") as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                assert len(rows) == 1, f"Expected 1 row in subscriber CSV, got {len(rows)}"
                assert rows[0]["role"] == "subscriber"
                assert rows[0]["pid"] == "12346"
                assert rows[0]["phase"] == "actor"

        finally:
            if push:
                push.close()
            if ctx:
                ctx.term()
            # Clean up IPC socket file
            try:
                if os.path.exists(ipc_socket):
                    os.remove(ipc_socket)
            except Exception:
                pass
            if logger_process.poll() is None:
                logger_process.terminate()
                logger_process.wait(timeout=0.5)
            else:
                # Log output if process exited
                stdout, stderr = logger_process.communicate()
                if stdout or stderr:
                    print(f"\nLogger STDOUT: {stdout.decode() if stdout else ''}")
                    print(f"Logger STDERR: {stderr.decode() if stderr else ''}")
