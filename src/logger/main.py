#!/usr/bin/env python3
import csv
import logging
import os
import signal
import time
from datetime import UTC, datetime

import zmq

try:
    from typing_extensions import override
except Exception:

    def override(f):  # type: ignore[misc]
        return f


def isoformat_nanos_now() -> str:
    ts_ns = time.time_ns()
    sec = ts_ns // 1_000_000_000
    nanos = ts_ns % 1_000_000_000
    dt = datetime.fromtimestamp(sec, tz=UTC)
    return f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{nanos:09d}+00:00"


class NanoFormatter(logging.Formatter):
    @override
    def formatTime(self, _record, _datefmt=None):
        ts_ns = time.time_ns()
        sec = ts_ns // 1_000_000_000
        nanos = ts_ns % 1_000_000_000
        dt = datetime.fromtimestamp(sec, tz=UTC)
        return f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{nanos:09d}Z"


def setup_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(
        NanoFormatter("%(asctime)s - %(name)s - PID:%(process)d - %(levelname)s - %(message)s")
    )
    logging.basicConfig(level=logging.INFO, handlers=[handler])


setup_logging()
logger = logging.getLogger(__name__)


def get_env_with_default(key: str, default: str) -> str:
    """Get environment variable, treating empty strings as missing."""
    value = os.getenv(key)
    return default if value is None or value == "" else value


STATS_DIR = get_env_with_default("STATS_DIR", "stats")
os.makedirs(STATS_DIR, exist_ok=True)
PUBLISHER_CSV = os.path.join(
    STATS_DIR, get_env_with_default("PUBLISHER_STATS_FILE", "publisher_stats.csv")
)
SUBSCRIBER_CSV = os.path.join(
    STATS_DIR, get_env_with_default("RECEIVER_STATS_FILE", "receiver_stats.csv")
)
BIND_ENDPOINT = get_env_with_default(
    "LOGGER_BIND", get_env_with_default("LOGGER_ENDPOINT", "tcp://127.0.0.1:5560")
)

CSV_HEADERS = [
    "role",
    "pid",
    "phase",
    "start_iso",
    "end_iso",
    "message_bytes",
    "total_messages",
    "transport",
    "measure_after",
    "batch_size",
    "recv_mode",
    "recv_timeout_ms",
    "iteration_count",
    "total_iterations",
    "msg_per_sec",
    "gb_per_sec",
    "status",
    "comment",
]

# Control messages use role="control" and command="shutdown" to stop the logger.
CONTROL_ROLE = "control"
CONTROL_COMMAND_SHUTDOWN = "shutdown"


def _read_csv_rows(file_path: str) -> list[dict[str, str]]:
    """Read CSV rows from file, return empty list on error."""
    with open(file_path, newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != CSV_HEADERS:
            logger.warning(f"CSV header mismatch in {file_path}, rewriting")
            return []
        return list(reader)


def _read_existing_rows(file_path: str) -> list[dict[str, str]]:
    """Read existing CSV rows, return empty list if file doesn't exist or has errors."""
    if not os.path.exists(file_path):
        return []

    try:
        return _read_csv_rows(file_path)
    except Exception as e:
        logger.warning(f"Error reading existing CSV {file_path}: {e}, will overwrite")
        return []


def append_csv_row(file_path: str, row: dict[str, str]):
    """Append a row to CSV by reading existing data, appending, and writing back."""
    try:
        rows = _read_existing_rows(file_path)
        rows.append(row)

        with open(file_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=CSV_HEADERS)
            writer.writeheader()
            writer.writerows(rows)
        logger.debug(f"Successfully wrote {len(rows)} rows to {file_path}")
    except Exception as e:
        logger.error(f"Failed to append row to {file_path}: {e}", exc_info=True)
        raise


def _create_csv_file(csv_path: str):
    """Create CSV file with header."""
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_HEADERS)
        writer.writeheader()


def _ensure_csv_files_exist():
    """Create CSV files with headers if they don't exist."""
    for csv_path in [PUBLISHER_CSV, SUBSCRIBER_CSV]:
        if not os.path.exists(csv_path):
            _create_csv_file(csv_path)


def _setup_zmq_socket() -> zmq.Socket:
    """Create and configure ZMQ PULL socket."""
    ctx = zmq.Context()
    pull = ctx.socket(zmq.PULL)
    try:
        pull.setsockopt(zmq.LINGER, 0)
        pull.setsockopt(zmq.TCP_KEEPALIVE, 1)
    except Exception:
        pass
    pull.bind(BIND_ENDPOINT)
    return pull


def _is_shutdown_command(msg: dict) -> bool:
    """Check if message is a shutdown command."""
    return msg.get("role") == CONTROL_ROLE and msg.get("command") == CONTROL_COMMAND_SHUTDOWN


def _write_stats_row(msg: dict):
    """Write stats row to appropriate CSV based on role."""
    row = {k: msg.get(k, "") for k in CSV_HEADERS}
    # Fill in missing config fields for stats output
    if not row["transport"] and "protocol" in msg:
        row["transport"] = msg["protocol"]
    if not row.get("recv_mode") and "recv_mode" in msg:
        row["recv_mode"] = msg["recv_mode"]
    if not row.get("recv_timeout_ms") and "recv_timeout_ms" in msg:
        row["recv_timeout_ms"] = msg["recv_timeout_ms"]

    role = row["role"]

    logger.info(f"Received stats message: role={role}, phase={row.get('phase', 'unknown')}")

    if role == "publisher":
        append_csv_row(PUBLISHER_CSV, row)
        logger.info(f"Wrote row to {PUBLISHER_CSV}")
    elif role == "subscriber":
        append_csv_row(SUBSCRIBER_CSV, row)
        logger.info(f"Wrote row to {SUBSCRIBER_CSV}")
    else:
        logger.warning(f"Unknown role '{role}', dropping: {row}")


def _process_message(pull: zmq.Socket) -> tuple[bool, dict | None]:
    """Receive and validate message, return (should_continue, message)."""
    try:
        msg = pull.recv_json(flags=zmq.NOBLOCK)
        logger.debug(f"Received message: {msg}")
    except zmq.Again:
        time.sleep(0.001)
        return True, None
    except Exception as e:
        logger.error(f"Error receiving JSON: {e}", exc_info=True)
        return True, None

    if not isinstance(msg, dict):
        logger.warning(f"Ignoring non-dict message: {msg}")
        return True, None

    if _is_shutdown_command(msg):
        logger.info("Received shutdown command; exiting logger loop")
        return False, None

    return True, msg


def _setup_signal_handlers() -> list[bool]:
    """Set up signal handlers, return mutable running flag list."""
    running = [True]

    def handle_sig(_signum, _frame):
        running[0] = False

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)
    return running


def _process_stats_loop(pull: zmq.Socket, running: list[bool]):
    """Main processing loop for stats messages."""
    while running[0]:
        should_continue, msg = _process_message(pull)
        if not should_continue:
            break
        if msg is None:
            continue

        try:
            _write_stats_row(msg)
        except Exception as e:
            logger.error(f"Failed writing row: {e}")


def _cleanup_socket(pull: zmq.Socket):
    """Clean up ZMQ socket and context."""
    try:
        pull.close()
    except Exception:
        pass
    try:
        pull.context.term()
    except Exception:
        pass


def main():
    _ensure_csv_files_exist()
    logger.info(f"Stats logger started (PID: {os.getpid()})")

    pull = _setup_zmq_socket()
    logger.info(f"Stats logger bound to {BIND_ENDPOINT}")

    running = _setup_signal_handlers()

    try:
        _process_stats_loop(pull, running)
    finally:
        logger.info("Shutting down stats logger...")
        _cleanup_socket(pull)
        logger.info("Stats logger exited")


if __name__ == "__main__":
    main()
