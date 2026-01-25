#!/usr/bin/env python3
"""Pure actor self-messaging benchmark - measures actor overhead without ZMQ."""
import asyncio
import csv
import logging
import os
import sys
import time
from datetime import UTC, datetime

from domo_actors import Actor, LocalStage
from domo_actors.actors.address import NumericAddress
from domo_actors.actors.definition import Definition
from domo_actors.actors.protocol import Protocol as ActorProtocol
from domo_actors.actors.protocol import ProtocolInstantiator

try:
    from typing_extensions import override
except Exception:

    def override(f):  # type: ignore[misc]
        return f


def isoformat_nanos_now() -> str:
    """Return current time in ISO format with nanosecond precision."""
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


class PureActorInstantiator(ProtocolInstantiator):
    def __init__(self, actor_class):
        self.actor_class = actor_class

    def instantiate(self, definition):
        return self.actor_class()


class PureActorProtocol(ActorProtocol):
    def __init__(self, actor_class):
        self.actor_class = actor_class

    def type(self) -> str:
        return "PureActor"

    def instantiator(self) -> ProtocolInstantiator:
        return PureActorInstantiator(self.actor_class)


class PureActor(Actor):
    """Pure actor that only does self-messaging - no ZMQ, no I/O."""

    def __init__(self):
        super().__init__()
        self.total_count = int(get_env_with_default("PUBSUB_MESSAGE_COUNT", "100000"))
        self.measure_after = int(get_env_with_default("PUBSUB_MEASURE_AFTER_COUNT", "10000"))
        self.batch_size = int(get_env_with_default("PUBSUB_BATCH_SIZE", "1000"))
        # Message bytes for GB/s calculation (theoretical, since pure actor has no I/O)
        self.message_bytes = int(get_env_with_default("PUBSUB_MESSAGE_BYTES", "1024"))
        self.messages_sent = 0
        self.start_time: float | None = None
        self.last_measure_time: float | None = None
        self.last_measure_count = 0
        self._self_ref = None
        self._shared_completion_event: asyncio.Event | None = None
        self._shared_exit_code: list[int] | None = None

    async def before_start(self):
        """Initialize before actor starts."""
        logger.info("PureActor starting - pure self-messaging benchmark")
        logger.info(f"  Total messages: {self.total_count}")
        logger.info(f"  Measure after: {self.measure_after}")
        logger.info(f"  Batch size: {self.batch_size}")

    async def one(self, remaining: int):
        """Process a batch of messages - pure self-messaging, no I/O.

        Batching reduces actor mailbox dispatches, allowing us to measure
        the theoretical maximum throughput of the actor system.
        """
        if remaining <= 0:
            await self._complete()
            return

        # Batch size: process multiple "messages" per actor call
        # This reduces mailbox overhead, similar to ZMQ subscriber batching
        batch_remaining = min(self.batch_size, remaining)

        # Initialize timing on first message
        if self.start_time is None:
            self.start_time = time.perf_counter()
            self.last_measure_time = self.start_time
            self.last_measure_count = 0

        # Process batch: count all messages in this batch
        for _ in range(batch_remaining):
            self.messages_sent += 1

            # Log progress periodically
            if self.messages_sent % self.measure_after == 0:
                self.log_progress()

        # Fire-and-forget: schedule next batch via actor mailbox
        # Batching reduces mailbox dispatches by batch_size (e.g., 1000x fewer calls)
        if self._self_ref is None:
            self._self_ref = self.self_as()
        self._self_ref.one(remaining - batch_remaining)  # Fire and forget

    def log_progress(self):
        """Log current throughput statistics."""
        if self.start_time is None:
            return

        current_time = time.perf_counter()
        if self.last_measure_time is None:
            self.last_measure_time = self.start_time
        elapsed = current_time - self.last_measure_time
        messages_in_period = self.messages_sent - self.last_measure_count

        if elapsed > 0:
            msg_per_sec = messages_in_period / elapsed
            logger.info(
                f"Progress: {self.messages_sent}/{self.total_count} messages | "
                f"{msg_per_sec:.2f} msg/s"
            )

        self.last_measure_time = current_time
        self.last_measure_count = self.messages_sent

    async def _complete(self):
        """Called when actor messaging is complete."""
        end_time = time.perf_counter()
        if self.start_time is None:
            logger.error("Actor completion: start_time is None, measurement invalid!")
            self.start_time = time.perf_counter() - 0.001

        total_elapsed = end_time - self.start_time
        if total_elapsed > 0:
            msg_per_sec = self.messages_sent / total_elapsed
            # Calculate theoretical GB/s (pure actor has no I/O, so this is theoretical)
            gb_per_sec = (msg_per_sec * self.message_bytes) / (1024**3)
            logger.info("=" * 80)
            logger.info("PURE ACTOR SELF-MESSAGING COMPLETE")
            logger.info(f"Total messages: {self.messages_sent}")
            logger.info(f"Total time: {total_elapsed:.4f} seconds")
            logger.info(f"Average throughput: {msg_per_sec:.2f} msg/s")
            logger.info(f"Theoretical throughput: {gb_per_sec:.6f} GB/s (no I/O)")
            logger.info("=" * 80)

            # Write stats to CSV
            self._write_stats(total_elapsed, msg_per_sec, gb_per_sec)

        # Signal completion - use getattr to get shared event (same pattern as publisher)
        completion_event = getattr(PureActor, "_shared_completion_event", None)
        if completion_event:
            completion_event.set()

    def _write_stats(self, total_elapsed: float, msg_per_sec: float, gb_per_sec: float):
        """Write statistics to CSV file."""
        stats_dir = "stats"
        os.makedirs(stats_dir, exist_ok=True)
        csv_file = os.path.join(stats_dir, "pure_actor_stats.csv")

        # Check if file exists to determine if we need headers
        file_exists = os.path.exists(csv_file)

        start_iso = isoformat_nanos_now() if self.start_time else ""
        end_iso = isoformat_nanos_now()

        with open(csv_file, "a", newline="") as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(
                    [
                        "pid",
                        "start_iso",
                        "end_iso",
                        "message_bytes",
                        "total_messages",
                        "batch_size",
                        "measure_after",
                        "total_time",
                        "msg_per_sec",
                        "gb_per_sec",
                        "status",
                    ]
                )

            writer.writerow(
                [
                    os.getpid(),
                    start_iso,
                    end_iso,
                    self.message_bytes,
                    self.messages_sent,
                    self.batch_size,
                    self.measure_after,
                    f"{total_elapsed:.4f}",
                    f"{msg_per_sec:.2f}",
                    f"{gb_per_sec:.6f}",
                    "ok",
                ]
            )

        logger.info(f"Stats written to {csv_file}")


async def _run_pure_actor():
    """Run the pure actor system."""
    stage = LocalStage()
    exit_code = 0
    completion_event = asyncio.Event()
    actor_exit_code = [0]

    # Set shared completion event on class BEFORE creating actor
    PureActor._shared_completion_event = completion_event
    PureActor._shared_exit_code = actor_exit_code

    try:
        address = NumericAddress(1)
        definition = Definition("PureActor", address)
        protocol = PureActorProtocol(PureActor)
        stage.actor_for(protocol, definition)

        # Brief wait to ensure actor is initialized
        await asyncio.sleep(0.5)

        # Start the messaging by getting actor proxy from directory
        actor_proxy = stage.directory().get(definition.address())
        if actor_proxy:
            total_count = int(get_env_with_default("PUBSUB_MESSAGE_COUNT", "100000"))
            actor_proxy.one(total_count)
        else:
            logger.error("Failed to get actor proxy from directory")
            exit_code = 1

        # Wait for completion event
        try:
            await asyncio.wait_for(completion_event.wait(), timeout=60.0)
            exit_code = actor_exit_code[0]
        except TimeoutError:
            logger.warning("Pure actor timeout waiting for completion")
            exit_code = 1
    except asyncio.CancelledError:
        logger.info("Pure actor system cancelled")
        exit_code = 0
    except Exception as e:
        logger.error(f"Pure actor system error: {e}", exc_info=True)
        exit_code = 1
    finally:
        await stage.close()

    return exit_code


def main():
    """Main entry point."""
    try:
        logger.info(f"Starting Pure Actor Benchmark (PID: {os.getpid()})")
        exit_code = asyncio.run(_run_pure_actor())
        sys.exit(exit_code)
    except KeyboardInterrupt:
        logger.info("Pure actor interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Pure actor error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
