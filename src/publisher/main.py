#!/usr/bin/env python3
import asyncio
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import zmq
from domo_actors import Actor, LocalStage
from domo_actors.actors.address import NumericAddress
from domo_actors.actors.definition import Definition
from domo_actors.actors.protocol import Protocol, ProtocolInstantiator

try:
    from typing_extensions import override
except Exception:  # gracefully degrade if typing_extensions not installed

    def override(f):  # type: ignore[misc]
        return f


# Nanosecond ISO-8601 timestamp helper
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


@dataclass
class StatsData:
    """Statistics data for sending to logger."""

    phase: str
    start_iso: str
    end_iso: str
    iteration_count: int
    total_iterations: int
    msg_per_sec: float
    gb_per_sec: float
    status: str = "ok"
    comment: str = ""


class PublisherInstantiator(ProtocolInstantiator):
    """Instantiator for PublisherActor."""

    def __init__(self, actor_class):
        self.actor_class = actor_class

    def instantiate(self, definition):
        return self.actor_class()


class PublisherProtocol(Protocol):
    """Protocol for PublisherActor."""

    def __init__(self, actor_class):
        self.actor_class = actor_class

    def type(self) -> str:
        return "PublisherActor"

    def instantiator(self) -> ProtocolInstantiator:
        return PublisherInstantiator(self.actor_class)


class PublisherActor(Actor):
    """Publisher actor that sends messages via ZMQ PUB socket using recursive self-calling."""

    def __init__(self):
        super().__init__()
        self.context = None
        self.pub_socket = None
        self.trigger_socket = None
        self.logger_socket = None
        self.logger_endpoint = get_env_with_default("LOGGER_ENDPOINT", "tcp://127.0.0.1:5560")
        self.message = None
        self.total_count = 0
        self.actor_phase_count = 0  # Store original actor phase count
        self.measure_after = 0
        self.transport = "tcp"
        self.message_bytes = 0
        self.messages_sent = 0
        self.start_time = None
        self.last_measure_time = None
        self.last_measure_count = 0
        self.actor_start_iso = None
        self.actor_end_iso = None
        self.baseline_start_iso = None
        self.baseline_end_iso = None
        self.actor_phase_rate = 0.0  # Rate measured during actor phase
        self.subscriber_warmup_rate = 0.0  # Rate from subscriber ACK (receiving rate)

    async def before_start(self):
        """Actor lifecycle hook - initialize ZMQ sockets and configuration."""
        # Read configuration from environment
        self.message_bytes = int(get_env_with_default("PUBSUB_MESSAGE_BYTES", "1024"))
        self.configured_count = int(get_env_with_default("PUBSUB_MESSAGE_COUNT", "10000"))
        self.transport = get_env_with_default("PUBSUB_TRANSPORT", "tcp")
        self.measure_after = int(get_env_with_default("PUBSUB_MEASURE_AFTER_COUNT", "1000"))
        self.target_seconds = int(get_env_with_default("PUBSUB_TARGET_SECONDS", "15"))
        self.enable_warmup = get_env_with_default("PUBSUB_ENABLE_WARMUP", "true").lower() != "false"
        self.measure_interval_seconds = int(
            get_env_with_default("PUBSUB_MEASURE_INTERVAL_SECONDS", "2")
        )
        # Batch size for actor phase - reduces mailbox dispatches by batch_size factor
        self._publish_batch_size = int(get_env_with_default("PUBSUB_BATCH_SIZE", "1000"))
        # Warmup count for actor phase - small fixed count to measure rate
        self.warmup_count = int(get_env_with_default("PUBSUB_WARMUP_COUNT", "100000"))

        # When warmup is enabled, actor phase uses warmup_count for rate measurement,
        # then baseline uses calculated count. Otherwise use configured count for both.
        if self.enable_warmup:
            self.total_count = self.warmup_count
            self.auto_baseline = True  # Will calculate baseline from rate
        else:
            self.total_count = self.configured_count
            self.auto_baseline = self.configured_count == 0

        # Pre-generate message
        self.message = ("x" * self.message_bytes).encode("utf-8")
        await self._setup_sockets()

    def _setup_logger_socket(self):
        """Set up optional logger PUSH socket."""
        try:
            self.logger_socket = self.context.socket(zmq.PUSH)
            try:
                # Set LINGER to allow blocking sends to complete before socket closes
                self.logger_socket.setsockopt(zmq.LINGER, 1000)
            except Exception:
                pass
            self.logger_socket.connect(self.logger_endpoint)
        except Exception as e:
            logger.warning(f"Could not connect to LOGGER_ENDPOINT {self.logger_endpoint}: {e}")

    def _calculate_hwm_value(self) -> int:
        """Calculate high water mark value for PUB socket."""
        if self.total_count > 0:
            return int(max(10_000_000, self.total_count * 2))
        return 10_000_000

    def _configure_tcp_send_buffer(self):
        """Configure TCP send buffer for high throughput."""
        try:
            self.pub_socket.setsockopt(zmq.SNDBUF, 8 * 1024 * 1024)
        except Exception:
            pass  # May not be available on all platforms

    def _configure_tcp_options(self):
        """Configure TCP-specific options for PUB socket."""
        if self.transport != "tcp":
            return
        self.pub_socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
        self.pub_socket.setsockopt(zmq.TCP_NODELAY, 1)
        self._configure_tcp_send_buffer()

    def _configure_pub_socket(self):
        """Configure PUB socket for maximum performance and no message loss."""
        try:
            self.pub_socket.setsockopt(zmq.LINGER, 0)
            hwm_value = self._calculate_hwm_value()
            self.pub_socket.setsockopt(zmq.SNDHWM, hwm_value)
            self._configure_tcp_options()
            self.pub_socket.setsockopt(zmq.BACKLOG, 1024)
        except Exception:
            pass

    def _bind_pub_socket(self):
        """Bind PUB socket to address."""
        if self.transport == "ipc":
            pub_addr = "ipc:///tmp/pubsub.ipc"
        else:
            pub_addr = "tcp://127.0.0.1:5555"
        try:
            self.pub_socket.bind(pub_addr)
        except zmq.ZMQError as e:
            logger.error(f"Failed to bind PUB socket to {pub_addr}: {e}", exc_info=True)
            raise
        logger.info(f"PUB socket bound to {pub_addr}")

    def _configure_trigger_socket(self):
        """Configure PULL socket for trigger messages."""
        try:
            self.trigger_socket.setsockopt(zmq.LINGER, 0)
            self.trigger_socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
            self.trigger_socket.setsockopt(zmq.RCVTIMEO, 10000)  # 10 second timeout
        except Exception:
            pass

    def _bind_trigger_socket(self):
        """Bind PULL trigger socket to address."""
        if self.transport == "ipc":
            trigger_addr = "ipc:///tmp/trigger.ipc"
        else:
            trigger_addr = "tcp://127.0.0.1:5556"
        try:
            self.trigger_socket.bind(trigger_addr)
        except zmq.ZMQError as e:
            logger.error(
                f"Failed to bind PULL trigger socket to {trigger_addr}: {e}", exc_info=True
            )
            raise
        logger.info(f"PULL socket bound to {trigger_addr}")

    def _initialize_timing(self):
        """Initialize timing for actor phase."""
        self.actor_start_iso = isoformat_nanos_now()
        self.start_time = time.perf_counter()
        self.last_measure_time = self.start_time
        self.last_measure_count = 0

    async def _setup_sockets(self):
        """Set up ZMQ sockets (called from before_start)."""

        logger.info("Publisher starting with config:")
        logger.info(f"  Message bytes: {self.message_bytes}")
        logger.info(f"  Total messages: {self.total_count}")
        logger.info(f"  Transport: {self.transport}")
        logger.info(f"  Measure after: {self.measure_after}")

        # Create ZMQ context and sockets
        self.context = zmq.Context()

        # Logger PUSH socket (optional)
        self._setup_logger_socket()

        # PUB socket for publishing messages
        self.pub_socket = self.context.socket(zmq.PUB)
        self._configure_pub_socket()
        self._bind_pub_socket()

        # PULL socket for trigger
        self.trigger_socket = self.context.socket(zmq.PULL)
        self._configure_trigger_socket()
        self._bind_trigger_socket()

        # Wait for trigger (non-blocking poll in async context to avoid blocking event loop)
        logger.info("Waiting for trigger signal (timeout: 10s)...")
        await self._wait_for_trigger_async()

        # Extra safety for ZMQ PUB/SUB slow-joiner: after receiving START, give the
        # subscriber a brief moment to finish subscription propagation before we
        # start publishing (prevents missed initial messages on short runs).
        await asyncio.sleep(0.2)

        # If warmup enabled, do baseline warmup first to calculate target count
        if self.enable_warmup:
            await self._do_baseline_warmup()

        # Initialize timing for actor phase (after warmup)
        self._initialize_timing()

        # Start publishing immediately after receiving trigger
        # This ensures publishing starts as soon as subscriber is ready
        logger.info("Starting to publish messages...")
        self_ref = self.self_as()
        # Fire and forget - actor method returns DeferredPromise, not a coroutine
        self_ref.publish_one(self.total_count)

    async def _do_baseline_warmup(self):
        """Do baseline warmup to measure rate, then calculate target count for both phases."""
        logger.info(f"Baseline warmup: sending {self.warmup_count:,} messages...")
        msg_view = memoryview(self.message)
        start = time.perf_counter()

        for _ in range(self.warmup_count):
            self.pub_socket.send(msg_view, copy=False)

        elapsed = time.perf_counter() - start
        send_rate = self.warmup_count / elapsed if elapsed > 0 else 0.0
        warmup_rate = self._get_warmup_rate_from_subscriber(self.warmup_count, elapsed)
        if warmup_rate <= 0:
            warmup_rate = send_rate
        target_count = int(warmup_rate * self.target_seconds * 1.5)
        target_count = max(target_count, self.warmup_count)

        self.total_count = target_count
        self.measure_after = max(1, int(warmup_rate * self.measure_interval_seconds))

        logger.info(f"Warmup rate: {warmup_rate:,.0f} msg/s → target: {target_count:,} messages")

    def _try_receive_trigger(self) -> bool:
        """Try to receive trigger message. Returns True if received."""
        if not self.trigger_socket.poll(timeout=100, flags=zmq.POLLIN):
            return False
        try:
            trigger_msg = self.trigger_socket.recv(zmq.NOBLOCK)
            logger.info(f"Received trigger: {trigger_msg}")
            return True
        except zmq.Again:
            return False

    async def _wait_for_trigger_async(self):
        """Wait for trigger signal asynchronously using polling to avoid blocking event loop."""
        timeout_seconds = 10.0
        poll_interval = 0.1
        elapsed = 0.0

        while elapsed < timeout_seconds:
            if self._try_receive_trigger():
                return
            await asyncio.sleep(poll_interval)
            elapsed += poll_interval

        # Timeout reached
        logger.error("FATAL: No trigger received from subscriber within 10 seconds")
        logger.error("Publisher cannot proceed without subscriber confirmation")
        self.cleanup()
        sys.exit(1)

    async def publish_one(self, remaining: int):
        """Publish a batch of messages and recursively call self if more remain.

        Batching reduces actor mailbox dispatches, significantly improving throughput.
        With batch_size=1000, we reduce mailbox overhead by ~1000x compared to
        sending one message per actor call.
        """
        if remaining <= 0:
            # All messages sent, signal completion
            await self._actor_complete()
            return

        # Ensure message is initialized
        if self.message is None:
            logger.error("Message not initialized, cannot publish")
            return

        # Process a batch of messages in this actor call
        batch_size = getattr(self, "_publish_batch_size", 1000)
        batch_to_send = min(batch_size, remaining)
        msg_view = memoryview(self.message)

        for _ in range(batch_to_send):
            self.pub_socket.send(msg_view, copy=False)
            self.messages_sent += 1

            # Log progress at measurement intervals
            if self.measure_after > 0 and self.messages_sent % self.measure_after == 0:
                self.log_progress()

        # Schedule next batch or completion via actor mailbox (fire and forget)
        new_remaining = remaining - batch_to_send
        self_ref = self.self_as()
        self_ref.publish_one(new_remaining)  # When new_remaining=0, triggers completion

    async def _actor_complete(self):
        """Called when actor publishing is complete."""
        await asyncio.sleep(0.01)  # Brief wait for any pending sends
        # Call completion handler - run in thread to avoid blocking async
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, self._complete_sync)

    def _complete_sync(self):
        """Synchronous completion handler - runs baseline and cleanup."""
        end_time = time.perf_counter()
        total_elapsed = end_time - self.start_time

        # Store actor phase rate for baseline calculation
        if total_elapsed > 0:
            self.actor_phase_rate = self.messages_sent / total_elapsed
            self.actor_phase_count = self.messages_sent
            self._log_actor_completion(total_elapsed)

        self._wait_for_actor_ack()
        self.run_baseline()

    def log_progress(self):
        """Log current throughput statistics."""
        current_time = time.perf_counter()
        elapsed = current_time - self.last_measure_time
        messages_in_period = self.messages_sent - self.last_measure_count

        if elapsed > 0:
            msg_per_sec = messages_in_period / elapsed
            bytes_per_sec = msg_per_sec * self.message_bytes
            gb_per_sec = bytes_per_sec / (1024**3)

            logger.info(
                f"Progress: {self.messages_sent}/{self.total_count} messages | "
                f"{msg_per_sec:.2f} msg/s | {gb_per_sec:.6f} GB/s"
            )

        self.last_measure_time = current_time
        self.last_measure_count = self.messages_sent

    def _build_stats_payload(self, stats: StatsData) -> dict:
        """Build stats payload dictionary."""
        # Use iteration_count (actual) for total_messages instead of configured count
        actual_total = stats.iteration_count if stats.iteration_count > 0 else self.total_count
        return {
            "role": "publisher",
            "pid": os.getpid(),
            "phase": stats.phase,
            "start_iso": stats.start_iso,
            "end_iso": stats.end_iso,
            "message_bytes": self.message_bytes,
            "total_messages": actual_total,
            "transport": self.transport,
            "measure_after": self.measure_after,
            "iteration_count": stats.iteration_count,
            "total_iterations": stats.total_iterations,
            "msg_per_sec": float(stats.msg_per_sec),
            "gb_per_sec": float(stats.gb_per_sec),
            "status": stats.status,
            "comment": stats.comment,
        }

    def send_stats(self, stats: StatsData) -> None:
        """Send stats to logger process using blocking send to ensure delivery."""
        if not self.logger_socket:
            return
        payload = self._build_stats_payload(stats)
        try:
            # Use blocking send to ensure message is delivered
            self.logger_socket.send_json(payload)
        except Exception as e:
            logger.warning(f"Failed to send stats to logger: {e}")

    def _log_actor_completion(self, total_elapsed: float):
        """Log actor phase completion and send stats."""
        avg_msg_per_sec = self.messages_sent / total_elapsed
        avg_bytes_per_sec = avg_msg_per_sec * self.message_bytes
        avg_gb_per_sec = avg_bytes_per_sec / (1024**3)

        logger.info("=" * 80)
        logger.info("ACTOR-BASED PUBLISHING COMPLETE")
        logger.info(f"Total messages: {self.messages_sent}")
        logger.info(f"Total time: {total_elapsed:.4f} seconds")
        logger.info(f"Average throughput: {avg_msg_per_sec:.2f} msg/s")
        logger.info(f"Average throughput: {avg_gb_per_sec:.6f} GB/s")
        logger.info("=" * 80)

        self.actor_end_iso = isoformat_nanos_now()
        self.send_stats(
            StatsData(
                phase="actor",
                start_iso=self.actor_start_iso or "",
                end_iso=self.actor_end_iso,
                iteration_count=self.messages_sent,
                total_iterations=self.total_count,
                msg_per_sec=avg_msg_per_sec,
                gb_per_sec=avg_gb_per_sec,
            )
        )

    def _try_receive_actor_ack(self) -> bool:
        """Try to receive actor ACK message. Returns True if received and processed."""
        try:
            actor_ack_msg = self.trigger_socket.recv(zmq.NOBLOCK)
            return self._process_actor_ack(actor_ack_msg)
        except zmq.Again:
            return False

    def _wait_for_actor_ack(self):
        """Wait for subscriber to confirm actor phase complete."""
        logger.info("Waiting for subscriber to confirm actor phase complete...")
        poll_timeout = 5.0
        poll_interval = 0.1
        elapsed = 0.0

        while elapsed < poll_timeout:
            if self._try_receive_actor_ack():
                return
            time.sleep(poll_interval)
            elapsed += poll_interval

        logger.warning("Timeout waiting for actor complete ACK, proceeding with baseline")

    def _process_actor_ack(self, ack_msg) -> bool:
        """Process actor ACK message and return True if processed successfully."""
        try:
            import json

            if isinstance(ack_msg, bytes):
                ack_decoded = ack_msg.decode("utf-8")
            else:
                ack_decoded = ack_msg
            data = json.loads(ack_decoded)
            logger.info(f"Received actor complete ACK (json): {data}")
            control = data.get("control")
            # Store subscriber's warmup rate for baseline calculation
            # Use subscriber's receiving rate, not publisher's sending rate
            if "warmup_rate" in data:
                self.subscriber_warmup_rate = float(data["warmup_rate"])
                logger.info(
                    f"Stored subscriber warmup rate: {self.subscriber_warmup_rate:.1f} msg/s"
                )
            # Only treat ACTOR_COMPLETE as actor completion
            if control == "actor_complete":
                return True
            # Warmup ACK is not actor completion
            if control == "warmup_complete":
                return False
            return True
        except (json.JSONDecodeError, ValueError, KeyError):
            logger.info(f"Received actor complete ACK: {ack_msg}")
            return True
        except Exception:
            return False

    def on_complete(self):
        """Called when all messages are sent."""
        end_time = time.perf_counter()
        total_elapsed = end_time - self.start_time

        if total_elapsed > 0:
            self._log_actor_completion(total_elapsed)

        self._wait_for_actor_ack()
        self.run_baseline()

    def _try_receive_baseline_ready(self) -> bool:
        """Try to receive baseline ready signal. Returns True if received."""
        try:
            ready_msg: bytes = self.trigger_socket.recv(zmq.NOBLOCK)
            logger.info(f"Received baseline trigger: {ready_msg!r}")
            return ready_msg == b"BASELINE_READY"
        except zmq.Again:
            return False

    def _try_receive_baseline_ready_safe(self) -> bool:
        """Try to receive baseline ready signal safely. Returns True if received."""
        try:
            return self._try_receive_baseline_ready()
        except Exception:
            logger.info("No baseline ready signal received; proceeding anyway")
            return True  # Signal to break loop

    def _wait_for_baseline_ready(self):
        """Wait for subscriber to signal baseline readiness."""
        logger.info("Waiting for baseline ready from subscriber...")
        while True:
            if self._try_receive_baseline_ready_safe():
                break
            time.sleep(0.1)

    def _calculate_baseline_count(self) -> int:
        """Use same count as actor phase (calculated from baseline warmup)."""
        count = int(self.total_count)
        logger.info(f"Baseline using same count as actor phase: {count:,}")
        return count

    def _send_baseline_count_to_subscriber(self, baseline_count: int):
        """Send the calculated baseline count to subscriber so it knows how many to expect."""
        try:
            import json

            msg = json.dumps({"control": "baseline_count", "count": baseline_count})
            self.pub_socket.send_string(msg)
            logger.info(f"Sent baseline count to subscriber: {baseline_count}")
        except Exception as e:
            logger.warning(f"Failed to send baseline count to subscriber: {e}")

    def _parse_warmup_ack(self, ack_msg) -> tuple[bool, float]:
        """Parse warmup ACK message. Returns (success, warmup_rate)."""
        import json

        try:
            if isinstance(ack_msg, bytes):
                ack_decoded = ack_msg.decode("utf-8")
            else:
                ack_decoded = ack_msg
            data = json.loads(ack_decoded)
            if data.get("control") == "warmup_complete":
                warmup_rate = float(data.get("warmup_rate", 0.0))
                logger.info(f"Received warmup_complete ack from subscriber: {data}")
                return True, warmup_rate
        except (json.JSONDecodeError, ValueError):
            logger.info(f"Received non-json ack during warmup: {ack_msg}")
            return True, 0.0
        return False, 0.0

    def _try_receive_warmup_ack(self) -> float:
        """Try to receive warmup ACK once. Returns warmup_rate if received, else 0.0."""
        try:
            ack_msg = self.trigger_socket.recv(zmq.NOBLOCK)
            success, warmup_rate = self._parse_warmup_ack(ack_msg)
            if success:
                return warmup_rate
        except zmq.Again:
            pass
        return 0.0

    def _poll_for_warmup_ack(self, ack_poll_timeout: float, ack_poll_interval: float) -> float:
        """Poll for warmup ACK from subscriber. Returns warmup_rate if received, else 0.0."""
        ack_elapsed = 0.0
        while ack_elapsed < ack_poll_timeout:
            warmup_rate = self._try_receive_warmup_ack()
            if warmup_rate > 0:
                return warmup_rate
            time.sleep(ack_poll_interval)
            ack_elapsed += ack_poll_interval
        return 0.0

    def _get_warmup_rate_from_subscriber(self, warmup_count: int, warm_elapsed: float) -> float:
        """Get warmup rate from subscriber ACK or fallback to send-side measurement."""
        ack_poll_timeout = 5.0
        ack_poll_interval = 0.05

        try:
            warmup_rate = self._poll_for_warmup_ack(ack_poll_timeout, ack_poll_interval)
            if warmup_rate > 0:
                return warmup_rate
        except Exception:
            pass

        if warm_elapsed > 0:
            warmup_rate = warmup_count / warm_elapsed
            logger.info(f"Warmup send-rate measured: {warmup_rate:.1f} msg/s (no receiver ack)")
            return warmup_rate

        return 0.0

    def _update_counts_from_warmup(self, warmup_rate: float):
        """Update total_count and measure_after based on warmup rate."""
        suggested = max(1, int(warmup_rate * self.target_seconds))
        self.total_count = suggested
        self.measure_after = max(1, int(warmup_rate * self.measure_interval_seconds))
        logger.info(
            f"Warmup estimated {warmup_rate:.1f} msg/s -> "
            f"total_count={self.total_count}, measure_after={self.measure_after}"
        )

    def _send_baseline_messages(self, start_time: float) -> tuple[float, float, float]:
        """Send baseline messages and return elapsed time and throughput metrics."""
        msg_view = memoryview(self.message)
        measure_after = self.measure_after
        total_count = self.total_count
        message_bytes = self.message_bytes

        # Optimized tight loop - minimize overhead
        for i in range(total_count):
            self.pub_socket.send(msg_view, copy=False)
            # Only check measurement interval periodically to reduce overhead
            if measure_after > 0 and (i + 1) % measure_after == 0:
                self._log_baseline_progress(i + 1, start_time)

        elapsed = time.perf_counter() - start_time
        msg_per_sec = total_count / elapsed if elapsed > 0 else 0.0
        gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)
        return elapsed, msg_per_sec, gb_per_sec

    def _log_baseline_progress(self, count: int, start_time: float):
        """Log baseline progress at measurement intervals."""
        elapsed = time.perf_counter() - start_time
        if elapsed > 0:
            msg_per_sec = count / elapsed
            gb_per_sec = (msg_per_sec * self.message_bytes) / (1024**3)
            logger.info(
                f"Baseline progress: {count}/{self.total_count} | "
                f"{msg_per_sec:.2f} msg/s | {gb_per_sec:.6f} GB/s"
            )

    def _send_extra_messages_if_needed(
        self, baseline_elapsed: float, baseline_msg_per_sec: float, baseline_start: float
    ) -> tuple[float, float, float]:
        """Send extra messages if baseline undershot target duration."""
        target = self._get_target_seconds()
        if not target or baseline_elapsed >= target:
            return (
                baseline_elapsed,
                baseline_msg_per_sec,
                ((baseline_msg_per_sec * self.message_bytes) / (1024**3)),
            )

        factor = target / baseline_elapsed if baseline_elapsed > 0 else 1.0
        extra = max(0, int(self.total_count * (factor - 1.0)))
        if extra <= 0:
            return (
                baseline_elapsed,
                baseline_msg_per_sec,
                ((baseline_msg_per_sec * self.message_bytes) / (1024**3)),
            )

        capped_extra = self._compute_capped_extra(extra, baseline_msg_per_sec)
        self._send_extra_messages(capped_extra, target, baseline_elapsed, extra)

        # Recompute metrics with extended run
        self.total_count += capped_extra
        new_elapsed = time.perf_counter() - baseline_start
        new_msg_per_sec = self.total_count / new_elapsed if new_elapsed > 0 else 0.0
        new_gb_per_sec = (new_msg_per_sec * self.message_bytes) / (1024**3)
        return new_elapsed, new_msg_per_sec, new_gb_per_sec

    def _get_target_seconds(self) -> float:
        """Get target seconds from environment or instance attribute."""
        try:
            return float(
                getattr(self, "target_seconds", 0)
                or get_env_with_default("PUBSUB_TARGET_SECONDS", "0")
            )
        except Exception:
            return 0.0

    def _compute_capped_extra(self, extra: int, baseline_msg_per_sec: float) -> int:
        """Compute safety-capped extra message count."""
        try:
            env_max_extra = get_env_with_default("PUBSUB_MAX_EXTRA_MESSAGES", "")
            if env_max_extra:
                max_extra_msgs = int(env_max_extra)
            else:
                max_extra_seconds = float(get_env_with_default("PUBSUB_MAX_EXTRA_SECONDS", "5"))
                max_extra_msgs = int(max_extra_seconds * baseline_msg_per_sec)
        except Exception:
            max_extra_msgs = extra

        return min(extra, max_extra_msgs) if max_extra_msgs > 0 else extra

    def _send_extra_messages(
        self, capped_extra: int, target: float, baseline_elapsed: float, extra: int
    ):
        """Send extra messages and log appropriate message."""
        if capped_extra < extra:
            logger.warning(
                f"Baseline undershot target {target}s "
                f"(measured {baseline_elapsed:.2f}s). "
                f"Requested extra {extra} messages, "
                f"capped to {capped_extra} by safety limits."
            )
        else:
            logger.info(
                f"Baseline undershot target {target}s "
                f"(measured {baseline_elapsed:.2f}s). "
                f"Sending extra {capped_extra} messages to extend run."
            )

        msg_view = memoryview(self.message)
        for _ in range(capped_extra):
            self.pub_socket.send(msg_view, copy=False)

    def _restore_timeout(self, original_timeout: int | None):
        """Restore socket timeout if it was changed."""
        if original_timeout is not None:
            try:
                self.trigger_socket.setsockopt(zmq.RCVTIMEO, original_timeout)
            except Exception:
                pass

    def _wait_for_baseline_ack(self):
        """Wait for subscriber to confirm baseline complete.

        Subscriber sends ACK after sending stats.
        """
        logger.info("Waiting for subscriber to confirm baseline complete...")
        original_timeout = self.trigger_socket.getsockopt(zmq.RCVTIMEO)
        try:
            self.trigger_socket.setsockopt(zmq.RCVTIMEO, 30000)  # 30 second timeout
            ack_msg = self.trigger_socket.recv()
            logger.info(f"Received baseline complete ACK: {ack_msg}")
        except zmq.Again:
            logger.warning("Timeout waiting for baseline complete ACK, proceeding with cleanup")
        except Exception as e:
            logger.warning(f"Error receiving baseline ACK: {e}, proceeding with cleanup")
        finally:
            self._restore_timeout(original_timeout)

    def run_baseline(self):
        """Run baseline benchmark with tight loop."""
        logger.info("Starting BASELINE tight loop benchmark...")

        # Calculate baseline count from actor phase rate
        baseline_count = self._calculate_baseline_count()
        self.total_count = baseline_count

        # Wait for subscriber to be ready, then send baseline count
        self._wait_for_baseline_ready()
        self._send_baseline_count_to_subscriber(baseline_count)

        self.baseline_start_iso = isoformat_nanos_now()
        baseline_start = time.perf_counter()
        baseline_elapsed, baseline_msg_per_sec, baseline_gb_per_sec = self._send_baseline_messages(
            baseline_start
        )

        if baseline_elapsed > 0:
            logger.info("=" * 80)
            logger.info("BASELINE TIGHT LOOP COMPLETE")
            logger.info(f"Total messages: {self.total_count}")
            logger.info(f"Total time: {baseline_elapsed:.4f} seconds")
            logger.info(f"Average throughput: {baseline_msg_per_sec:.2f} msg/s")
            logger.info(f"Average throughput: {baseline_gb_per_sec:.6f} GB/s")
            logger.info("=" * 80)

            baseline_elapsed, baseline_msg_per_sec, baseline_gb_per_sec = (
                self._send_extra_messages_if_needed(
                    baseline_elapsed, baseline_msg_per_sec, baseline_start
                )
            )

            self.baseline_end_iso = isoformat_nanos_now()
            self.send_stats(
                StatsData(
                    phase="baseline",
                    start_iso=self.baseline_start_iso or "",
                    end_iso=self.baseline_end_iso,
                    iteration_count=self.total_count,
                    total_iterations=self.total_count,
                    msg_per_sec=baseline_msg_per_sec,
                    gb_per_sec=baseline_gb_per_sec,
                )
            )

        self._wait_for_baseline_ack()
        self.cleanup()

    def _close_logger_socket(self):
        """Close logger socket with error handling."""
        if self.logger_socket:
            try:
                self.logger_socket.close()
                time.sleep(0.1)  # Brief delay to ensure message delivery
            except Exception:
                pass

    def _close_socket_safely(self, socket: zmq.Socket | None):
        """Close a ZMQ socket safely."""
        if socket:
            try:
                socket.setsockopt(zmq.LINGER, 0)
                socket.close()
            except Exception:
                pass

    def _destroy_context_modern(self):
        """Destroy context using modern destroy() method."""
        if hasattr(self.context, "destroy"):
            self.context.destroy(linger=0)
            return True
        return False

    def _destroy_context_legacy(self):
        """Destroy context using legacy method for older pyzmq versions."""
        self._close_socket_safely(self.pub_socket)
        self._close_socket_safely(self.trigger_socket)
        self.context.term()

    def _cleanup_zmq_resources(self):
        """Clean up ZMQ context and sockets."""
        if not self.context:
            return

        try:
            self._close_logger_socket()
            if not self._destroy_context_modern():
                self._destroy_context_legacy()
        except Exception:
            try:
                self.context.term()
            except Exception:
                pass
        finally:
            self.context = None
            self.logger_socket = None
            self.pub_socket = None
            self.trigger_socket = None

    def _signal_completion(self):
        """Signal completion via shared event."""
        completion_event = getattr(PublisherActor, "_shared_completion_event", None)
        shared_exit_code = getattr(PublisherActor, "_shared_exit_code", None)
        if shared_exit_code:
            shared_exit_code[0] = 0
        if completion_event:
            completion_event.set()

    def cleanup(self):
        """Clean up ZMQ resources robustly by destroying context (automatically closes all sockets).

        Context is only destroyed after subscriber has confirmed completion or timed out.
        Logger socket is closed last to ensure stats messages are delivered.
        """
        logger.info("Cleaning up publisher...")
        self._cleanup_zmq_resources()
        self._signal_completion()
        logger.info("Publisher exiting")

    def on_stop(self):
        """Called when stopping."""
        self.cleanup()

    async def _wait_for_trigger(self):
        """Wait for subscriber trigger signal."""
        logger.info("Waiting for trigger signal (timeout: 10s)...")
        try:
            trigger_msg = self.trigger_socket.recv()
            logger.info(f"Received trigger: {trigger_msg}")
        except zmq.Again:
            logger.error("FATAL: No trigger received from subscriber within 10 seconds")
            logger.error("Publisher cannot proceed without subscriber confirmation")
            self.cleanup()
            sys.exit(1)


def main():
    """Main entry point."""
    try:
        logger.info(f"Starting Publisher (PID: {os.getpid()})")
        # Create actor and stage, run until complete
        exit_code = asyncio.run(_run_publisher())
        sys.exit(exit_code)

    except KeyboardInterrupt:
        logger.info("Publisher interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Publisher error: {e}", exc_info=True)
        sys.exit(1)


async def _run_publisher():
    """Run the publisher actor system."""
    stage = LocalStage()
    exit_code = 0
    completion_event = asyncio.Event()
    actor_exit_code = [0]  # Use list to allow modification from nested function

    # Set shared completion event on class BEFORE creating actor
    PublisherActor._shared_completion_event = completion_event
    PublisherActor._shared_exit_code = actor_exit_code

    try:
        address = NumericAddress(1)
        definition = Definition("PublisherActor", address)
        protocol = PublisherProtocol(PublisherActor)
        # Create actor - before_start() will set up sockets, wait for trigger, and start publishing
        stage.actor_for(protocol, definition)

        # Actor's before_start will set up sockets, wait for trigger, and start publishing
        # The actor starts publishing automatically after receiving the trigger
        # Brief wait to ensure actor is initialized
        await asyncio.sleep(0.5)

        # Wait for completion event (set by cleanup() via executor SystemExit handler)
        # Use timeout based on PUBSUB_TIMEOUT_SECONDS + buffer for baseline phase
        timeout_seconds = float(get_env_with_default("PUBSUB_TIMEOUT_SECONDS", "60"))
        # Add buffer for baseline phase (typically takes similar time as actor phase)
        total_timeout = (timeout_seconds * 2) + 10.0  # 2x timeout + 10s buffer
        try:
            await asyncio.wait_for(completion_event.wait(), timeout=total_timeout)
            exit_code = actor_exit_code[0]
        except TimeoutError:
            logger.error(f"Publisher timeout after {total_timeout}s waiting for completion")
            exit_code = 1
    except asyncio.CancelledError:
        logger.info("Publisher actor system cancelled")
        exit_code = 0
    except Exception as e:
        logger.error(f"Publisher actor system error: {e}", exc_info=True)
        exit_code = 1
    finally:
        await stage.close()

    return exit_code


if __name__ == "__main__":
    main()
