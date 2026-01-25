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
except Exception:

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


class SubscriberInstantiator(ProtocolInstantiator):
    """Instantiator for SubscriberActor."""

    def __init__(self, actor_class):
        self.actor_class = actor_class

    def instantiate(self, definition):
        return self.actor_class()


class SubscriberProtocol(Protocol):
    """Protocol for SubscriberActor."""

    def __init__(self, actor_class):
        self.actor_class = actor_class

    def type(self) -> str:
        return "SubscriberActor"

    def instantiator(self) -> ProtocolInstantiator:
        return SubscriberInstantiator(self.actor_class)


class SubscriberActor(Actor):
    """Subscriber actor that receives messages via ZMQ SUB socket using recursive self-calling."""

    def __init__(self):
        super().__init__()
        self.context = None
        self.sub_socket = None
        self.trigger_socket = None
        self.logger_socket = None
        self.logger_endpoint = get_env_with_default("LOGGER_ENDPOINT", "tcp://127.0.0.1:5560")
        self.total_count = 0
        self.measure_after = 0
        self.transport = "tcp"
        self.message_bytes = 0
        self.timeout_seconds = 5
        self.messages_received = 0
        self.start_time = None
        self.actor_start_iso = None
        self.actor_end_iso = None
        self.last_measure_time = None
        self.last_measure_count = 0
        self.baseline_mode = False
        self.baseline_start_time = None
        self.baseline_start_iso = None
        self.baseline_end_iso = None
        self.baseline_count = 0
        self.baseline_timed_out = False
        self._completion_event = None
        self._exit_code = 0
        self._self_ref = None  # Cache self_as() result to avoid repeated proxy creation
        self._batch_count = 0  # Track batches for periodic yielding
        self._actor_phase_count = 0  # Store actor phase message count for baseline
        self._yield_future: asyncio.Future | None = (
            None  # Cached done Future for efficient yielding
        )
        self._warmup_count = 0  # Warmup message count threshold
        self._warmup_ack_sent = False  # Track if warmup ACK has been sent

    def _parse_receive_strategy(self, recv_strategy: str):
        """Parse receive strategy from environment variable."""
        if ":" in recv_strategy:
            parts = recv_strategy.split(":", 1)
            self.recv_mode = parts[0].lower()
            try:
                self.recv_timeout_ms = int(parts[1])
            except (ValueError, IndexError):
                self.recv_timeout_ms = 10  # Default timeout
        else:
            self.recv_mode = recv_strategy.lower()
            self.recv_timeout_ms = 10  # Default timeout

    def _load_configuration(self):
        """Load configuration from environment variables."""
        self.message_bytes = int(get_env_with_default("PUBSUB_MESSAGE_BYTES", "1024"))
        self.configured_count = int(get_env_with_default("PUBSUB_MESSAGE_COUNT", "10000"))
        self.transport = get_env_with_default("PUBSUB_TRANSPORT", "tcp")
        self.measure_after = int(get_env_with_default("PUBSUB_MEASURE_AFTER_COUNT", "1000"))
        self.timeout_seconds = int(get_env_with_default("PUBSUB_TIMEOUT_SECONDS", "30"))
        self.measure_interval_seconds = int(
            get_env_with_default("PUBSUB_MEASURE_INTERVAL_SECONDS", "2")
        )
        self.target_seconds = int(get_env_with_default("PUBSUB_TARGET_SECONDS", "10"))
        self._warmup_count = int(get_env_with_default("PUBSUB_WARMUP_COUNT", "100000"))
        self._warmup_ack_sent = False
        self.batch_size = int(get_env_with_default("PUBSUB_BATCH_SIZE", "1000"))
        recv_strategy = get_env_with_default("PUBSUB_RECV_STRATEGY", "poll")
        self._parse_receive_strategy(recv_strategy)

        # When warmup is enabled, actor phase uses warmup_count for rate measurement,
        # then baseline uses calculated count from publisher. Otherwise use configured count.
        self.enable_warmup = get_env_with_default("PUBSUB_ENABLE_WARMUP", "true").lower() != "false"
        if self.enable_warmup:
            self.total_count = self._warmup_count
        else:
            self.total_count = self.configured_count

    def _log_configuration(self):
        """Log subscriber configuration."""
        logger.info("Subscriber starting with config:")
        logger.info(f"  Message bytes: {self.message_bytes}")
        logger.info(f"  Total messages: {self.total_count}")
        logger.info(f"  Transport: {self.transport}")
        logger.info(f"  Measure after: {self.measure_after}")
        logger.info(f"  Batch size: {self.batch_size}")
        if self.recv_mode == "recv_timeout":
            logger.info(f"  Receive strategy: {self.recv_mode} (timeout: {self.recv_timeout_ms}ms)")
        elif self.recv_mode == "recv_blocking":
            logger.info(f"  Receive strategy: {self.recv_mode} (blocking - no polling overhead)")
        else:
            logger.info(f"  Receive strategy: {self.recv_mode} (poll + non-blocking recv)")
        logger.info(f"  Timeout: {self.timeout_seconds}s")

    async def before_start(self):
        """Actor lifecycle hook - initialize ZMQ sockets and configuration."""
        self._load_configuration()
        self._log_configuration()

        # Create completion event for signaling main loop
        self._completion_event = asyncio.Event()

        # Create ZMQ context and sockets
        self.context = zmq.Context()
        await self._setup_sockets()

    def _configure_tcp_options(self, socket: zmq.Socket):
        """Configure TCP-specific socket options."""
        if self.transport == "tcp":
            socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
            socket.setsockopt(zmq.TCP_NODELAY, 1)  # type: ignore[attr-defined]
            try:
                socket.setsockopt(zmq.RCVBUF, 8 * 1024 * 1024)
            except Exception:
                pass

    def _configure_high_performance_socket(self, socket: zmq.Socket, hwm_value: int):
        """Configure socket for high performance and no message loss."""
        try:
            socket.setsockopt(zmq.LINGER, 0)
            socket.setsockopt(zmq.RCVHWM, hwm_value)
            self._configure_tcp_options(socket)
        except Exception:
            pass

    def _configure_logger_socket_options(self):
        """Configure logger socket options (LINGER, SNDTIMEO)."""
        try:
            self.logger_socket.setsockopt(zmq.LINGER, 1000)
            self.logger_socket.setsockopt(zmq.SNDTIMEO, 1000)
        except Exception:
            pass

    def _close_logger_socket_safe(self):
        """Safely close logger socket if it exists."""
        if self.logger_socket:
            try:
                self.logger_socket.close()
            except Exception:
                pass
            self.logger_socket = None

    async def _try_connect_logger_socket(self, attempt: int) -> bool:
        """Try to connect logger socket once. Returns True if successful."""
        try:
            self.logger_socket = self.context.socket(zmq.PUSH)
            self._configure_logger_socket_options()
            self.logger_socket.connect(self.logger_endpoint)
            await asyncio.sleep(0.1)
            logger.info(f"Logger socket connected to {self.logger_endpoint} (attempt {attempt})")
            return True
        except Exception as e:
            logger.warning(f"Failed to connect logger socket (attempt {attempt}): {e}")
            self._close_logger_socket_safe()
            return False

    async def _setup_logger_socket(self):
        """Set up optional logger PUSH socket with retry logic."""
        max_retries = 5
        retry_delay = 0.2

        for attempt in range(1, max_retries + 1):
            if await self._try_connect_logger_socket(attempt):
                return

            if attempt < max_retries:
                logger.warning(
                    f"Failed to connect logger socket "
                    f"(attempt {attempt}/{max_retries}). Retrying..."
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 1.5, 1.0)  # Cap at 1s
            else:
                logger.error(
                    f"Failed to connect logger socket after {max_retries} attempts. "
                    f"Stats will not be logged to CSV."
                )

    def _configure_sub_socket_options(self):
        """Configure SUB socket options for receiving messages."""
        self.sub_socket.setsockopt(zmq.SUBSCRIBE, b"")
        # Set socket-level timeout (for recv_timeout mode)
        # For poll mode, we use poll() with timeout=0, so this is less critical
        timeout_milliseconds = self.timeout_seconds * 1000
        self.sub_socket.setsockopt(zmq.RCVTIMEO, timeout_milliseconds)

    def _calculate_sub_socket_hwm(self) -> int:
        """Calculate high water mark value for SUB socket."""
        default_hwm = 10_000_000
        if self.total_count > 0:
            calculated_hwm = self.total_count * 2
            return int(max(default_hwm, calculated_hwm))
        return default_hwm

    def _get_sub_socket_address(self) -> str:
        """Get SUB socket address based on transport type."""
        if self.transport == "ipc":
            return "ipc:///tmp/pubsub.ipc"
        return "tcp://127.0.0.1:5555"

    async def _try_connect_sub_socket(self, sub_address: str, attempt: int) -> bool:
        """Try to connect SUB socket once. Returns True if successful."""
        try:
            self.sub_socket.connect(sub_address)
            logger.info(f"SUB socket connected to {sub_address} (attempt {attempt})")
            await asyncio.sleep(0.1)  # Give connection time to establish
            return True
        except zmq.ZMQError as e:
            logger.debug(f"Failed to connect SUB socket (attempt {attempt}): {e}")
            return False

    async def _connect_sub_socket_with_retry(self, sub_address: str):
        """Connect SUB socket with exponential backoff retry logic."""
        max_retries = 10
        retry_delay = 0.1

        for attempt in range(1, max_retries + 1):
            if await self._try_connect_sub_socket(sub_address, attempt):
                return

            if attempt < max_retries:
                logger.warning(
                    f"Failed to connect SUB socket "
                    f"(attempt {attempt}/{max_retries}). Retrying..."
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 1.5, 1.0)  # Cap at 1s
            else:
                error_msg = (
                    f"Failed to connect SUB socket to {sub_address} after {max_retries} attempts"
                )
                logger.error(error_msg, exc_info=True)
                raise RuntimeError(error_msg)

    async def _setup_sub_socket(self):
        """Set up and connect SUB socket for receiving messages with retry logic."""
        self.sub_socket = self.context.socket(zmq.SUB)
        self._configure_sub_socket_options()

        hwm_value = self._calculate_sub_socket_hwm()
        self._configure_high_performance_socket(self.sub_socket, hwm_value)

        sub_address = self._get_sub_socket_address()
        await self._connect_sub_socket_with_retry(sub_address)

    async def _try_connect_trigger_socket(self, trigger_addr: str, attempt: int) -> bool:
        """Try to connect trigger socket once. Returns True if successful."""
        try:
            self.trigger_socket.connect(trigger_addr)
            logger.info(f"PUSH socket connected to {trigger_addr} (attempt {attempt})")
            await asyncio.sleep(0.2)  # Give connection time to establish
            return True
        except zmq.ZMQError:
            return False

    async def _handle_connection_retry(
        self, attempt: int, max_retries: int, retry_delay: float
    ) -> float:
        """Handle connection retry logic. Returns updated retry_delay."""
        if attempt < max_retries:
            logger.warning(
                f"Failed to connect PUSH trigger socket "
                f"(attempt {attempt}/{max_retries}). Retrying..."
            )
            await asyncio.sleep(retry_delay)
            return min(retry_delay * 1.5, 1.0)  # Cap at 1s
        else:
            error_msg = f"Failed to connect PUSH trigger socket after {max_retries} attempts"
            logger.error(error_msg, exc_info=True)
            raise RuntimeError(error_msg)

    async def _connect_trigger_socket_with_retry(self, trigger_addr: str):
        """Connect trigger socket with exponential backoff retry logic."""
        max_retries = 10
        retry_delay = 0.1

        for attempt in range(1, max_retries + 1):
            if await self._try_connect_trigger_socket(trigger_addr, attempt):
                return

            retry_delay = await self._handle_connection_retry(attempt, max_retries, retry_delay)

    async def _setup_trigger_socket(self):
        """Set up and connect PUSH socket for triggering publisher with retry logic."""
        self.trigger_socket = self.context.socket(zmq.PUSH)
        try:
            self.trigger_socket.setsockopt(zmq.LINGER, 0)
            self.trigger_socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
            self.trigger_socket.setsockopt(zmq.SNDTIMEO, 5000)  # 5s send timeout
        except Exception:
            pass

        trigger_addr = (
            "ipc:///tmp/trigger.ipc" if self.transport == "ipc" else "tcp://127.0.0.1:5556"
        )

        await self._connect_trigger_socket_with_retry(trigger_addr)

    async def _try_send_trigger(self) -> bool:
        """Try to send trigger once. Returns True if successful."""
        try:
            self.trigger_socket.send(b"START", zmq.NOBLOCK)
            logger.info("Trigger sent successfully")
            return True
        except zmq.Again:
            return False
        except zmq.ZMQError as e:
            logger.error(f"Error sending trigger: {e}", exc_info=True)
            return False

    async def _wait_before_retry(self, retry_delay: float, attempt: int, max_retries: int) -> float:
        """Wait before retrying trigger send. Returns updated retry delay."""
        if attempt < max_retries - 1:
            logger.warning(f"Trigger send blocked, retrying in {retry_delay}s...")
            await asyncio.sleep(retry_delay)
            return retry_delay * 1.5
        logger.error("Failed to send trigger after multiple attempts")
        return retry_delay

    async def _send_trigger_with_retry(self) -> bool:
        """Send trigger to publisher with retry logic. Returns True if successful."""
        max_retries = 5
        retry_delay_seconds = 0.2

        for attempt in range(max_retries):
            attempt_number = attempt + 1
            logger.info(f"Sending trigger to publisher (attempt {attempt_number}/{max_retries})...")

            if await self._try_send_trigger():
                return True

            retry_delay_seconds = await self._wait_before_retry(
                retry_delay_seconds, attempt, max_retries
            )

        return False

    def _initialize_receiving_state(self):
        """Initialize state for receiving messages."""
        self.actor_start_iso = isoformat_nanos_now()
        self.start_time = time.perf_counter()
        self.last_measure_time = self.start_time
        self.last_measure_count = 0

    async def _send_trigger_and_start_receiving(self):
        """Send trigger to publisher with retry logic and start receiving."""
        logger.info("Sending trigger to publisher...")
        # Publisher should already be ready (run.sh waits for it), but use retry just in case
        if not await self._send_trigger_with_retry():
            raise RuntimeError("Could not send trigger to publisher")

        await asyncio.sleep(0.2)  # Brief wait for publisher to receive trigger and start publishing

        if self.enable_warmup:
            await self._receive_warmup_messages()

        self._initialize_receiving_state()
        logger.info("Starting to receive messages...")
        self._self_ref = self.self_as()  # Cache for reuse
        self._self_ref.receive_one(self.total_count)

    async def _receive_warmup_messages(self):
        """Receive warmup messages, calculate target, and send warmup ACK."""
        logger.info(f"Warmup: receiving {self._warmup_count:,} messages...")
        start = time.perf_counter()
        for _ in range(self._warmup_count):
            _ = self.sub_socket.recv(copy=False)
        elapsed = time.perf_counter() - start

        warmup_rate = self._warmup_count / elapsed if elapsed > 0 else 0.0
        self._send_warmup_ack_message(warmup_rate)
        self._warmup_ack_sent = True

        target_count = int(warmup_rate * self.target_seconds * 1.5)
        target_count = max(target_count, self._warmup_count)
        self.total_count = target_count
        self.measure_after = max(1, int(warmup_rate * self.measure_interval_seconds))
        logger.info(f"Warmup rate: {warmup_rate:,.0f} msg/s → target: {target_count:,}")

    async def _setup_sockets(self):
        """Set up ZMQ sockets (called from before_start)."""
        await self._setup_logger_socket()
        await self._setup_sub_socket()
        # ZMQ PUB/SUB has a "slow joiner" problem: even after connect() returns, the
        # subscription may take a moment to propagate to the publisher. If we send
        # the START trigger too early, the publisher can publish immediately and
        # the subscriber may miss initial messages (small runs can then hang).
        await asyncio.sleep(0.2)
        await self._setup_trigger_socket()
        await self._send_trigger_and_start_receiving()

    def _is_timeout_reached(self, start_time: float, timeout_seconds: float) -> bool:
        """Check if timeout duration has been exceeded."""
        elapsed_seconds = time.perf_counter() - start_time
        return elapsed_seconds >= timeout_seconds

    def _check_timeout(self, start_time: float, timeout_seconds: float) -> bool:
        """Check if timeout has been reached and handle it. Returns True if timeout occurred."""
        if not self._is_timeout_reached(start_time, timeout_seconds):
            return False

        # Timeout reached - handle it
        if self.messages_received == 0:
            self._handle_receive_timeout()
            return True

        logger.warning(
            f"Timeout reached but received " f"{self.messages_received}/{self.total_count} messages"
        )
        self._handle_receive_timeout()
        return True

    async def _check_early_completion(
        self, no_message_start: float | None, current_time: float
    ) -> tuple[bool, float | None]:
        """Check if we should complete early due to no messages for 10s.

        Returns (should_complete, updated_no_message_start).
        """
        if no_message_start is None:
            return False, current_time

        if current_time - no_message_start >= 10.0:
            threshold = int(self.total_count * 0.9)
            if self.total_count > 0 and self.messages_received >= threshold:
                logger.info(
                    f"No messages for 10s, completing with "
                    f"{self.messages_received} messages "
                    f"(expected {self.total_count}, threshold: {threshold})"
                )
                await self._actor_complete()
                return True, current_time

        return False, no_message_start

    async def _receive_blocking_batch(self, batch_size: int) -> int:
        """Receive a batch of messages using blocking recv mode.

        Returns number of messages received.

        ⚠️ PERFORMANCE CRITICAL: This method is in a hot path. Message processing logic
        is INLINED here to avoid function call overhead. DO NOT extract into separate methods.
        """
        messages_received = 0

        while messages_received < batch_size:
            # Check if we've already received all messages before blocking
            if self.total_count > 0 and self.messages_received >= self.total_count:
                break

            try:
                _ = self.sub_socket.recv(copy=False)
            except zmq.Again:
                # Should not happen with blocking recv, but handle gracefully
                break

            # Process received message
            self._process_received_message()
            messages_received += 1

        return messages_received

    async def _handle_timeout_during_receive(
        self, no_message_start: float | None
    ) -> tuple[bool, float | None]:
        """Handle timeout during receive. Returns (should_complete, updated_no_message_start)."""
        current_time = time.perf_counter()
        should_complete, no_message_start = await self._check_early_completion(
            no_message_start, current_time
        )
        return should_complete, no_message_start

    async def _receive_one_message_with_timeout(
        self, no_message_start: float | None
    ) -> tuple[bool, float | None]:
        """Try to receive one message with timeout. Returns (success, updated_no_message_start)."""
        try:
            _ = self.sub_socket.recv(copy=False)
            return True, None
        except zmq.Again:
            should_complete, no_message_start = await self._handle_timeout_during_receive(
                no_message_start
            )
            if should_complete:
                return False, no_message_start
            return False, no_message_start

    def _process_received_message(self):
        """Process a received message (warmup ACK, completion check, progress logging)."""
        self.messages_received += 1

        if (
            not self._warmup_ack_sent
            and self._warmup_count > 0
            and self.messages_received >= self._warmup_count
        ):
            self._send_warmup_ack_from_actor_phase()

        if self.messages_received % self.measure_after == 0:
            self.log_progress()

    def _should_complete_after_receive(self) -> bool:
        """Check if we should complete after receiving a message."""
        return bool(self.total_count > 0 and self.messages_received >= self.total_count)

    async def _receive_timeout_batch_loop(
        self, batch_size: int, no_message_start: float | None
    ) -> tuple[int, float | None]:
        """Receive messages in timeout batch loop. Returns (count, updated_no_message_start)."""
        messages_received = 0
        while messages_received < batch_size:
            success, no_message_start = await self._receive_one_message_with_timeout(
                no_message_start
            )
            if not success:
                return messages_received, no_message_start if no_message_start is not None else None

            self._process_received_message()
            messages_received += 1

            if self._should_complete_after_receive():
                return messages_received, no_message_start

        return messages_received, no_message_start

    async def _receive_timeout_batch(
        self, batch_size: int, no_message_start: float | None
    ) -> tuple[int, float | None]:
        """Receive a batch using timeout mode. Returns (count, updated_no_message_start).

        ⚠️ PERFORMANCE CRITICAL: Inlined message processing to avoid function call overhead.
        """
        old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
        try:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, self.recv_timeout_ms)
            return await self._receive_timeout_batch_loop(batch_size, no_message_start)
        finally:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)

    async def _receive_poll_batch(
        self, batch_size: int, no_message_start: float | None
    ) -> tuple[int, float | None]:
        """Receive a batch using poll mode. Returns (count, updated_no_message_start).

        ⚠️ PERFORMANCE CRITICAL: Inlined message processing to avoid function call overhead.
        """
        if not self.sub_socket.poll(timeout=0, flags=zmq.POLLIN):
            return await self._handle_no_poll_messages(no_message_start)

        messages_received = 0
        while messages_received < batch_size:
            try:
                _ = self.sub_socket.recv(zmq.NOBLOCK, copy=False)
            except zmq.Again:
                break

            # Process received message
            self._process_received_message()
            messages_received += 1

            # Complete if we've received the adjusted total_count
            if self.total_count > 0 and self.messages_received >= self.total_count:
                return messages_received, no_message_start

            no_message_start = None
        return messages_received, no_message_start

    async def _handle_no_poll_messages(
        self, no_message_start: float | None
    ) -> tuple[int, float | None]:
        """Handle case when poll returns no messages."""
        current_time = time.perf_counter()
        should_complete, no_message_start = await self._check_early_completion(
            no_message_start, current_time
        )
        if should_complete:
            return 0, no_message_start
        return 0, no_message_start

    def _try_receive_one_message(self) -> bool:
        """Try to receive one message. Returns True if successful."""
        try:
            _ = self.sub_socket.recv(copy=False)
            return True
        except zmq.Again:
            return False

    async def _handle_receive_failure_in_loop(
        self, no_message_start: float | None
    ) -> tuple[bool, float | None]:
        """Handle receive failure and check for early completion."""
        return await self._handle_timeout_during_receive(no_message_start)

    async def _receive_with_timeout_loop(
        self, batch_remaining: int, no_message_start: float | None
    ) -> tuple[int, int, float | None]:
        """Receive messages in loop with timeout configured. Returns (count, consecutive, start).

        ⚠️ PERFORMANCE CRITICAL: This method is in a hot path called for every message batch.
        Message processing logic is INLINED here to avoid function call overhead.
        DO NOT extract message processing into a separate method - it would add overhead
        on the critical path. Profile shows this path handles 100k+ messages per second.
        """
        messages_in_batch = 0
        consecutive_no_message = 0

        while messages_in_batch < batch_remaining:
            if not self._try_receive_one_message():
                should_complete, no_message_start = await self._handle_receive_failure_in_loop(
                    no_message_start
                )
                if should_complete:
                    return messages_in_batch, consecutive_no_message, no_message_start
                break

            self._process_received_message()

            if self._should_complete_after_receive():
                await self._actor_complete()
                return messages_in_batch, consecutive_no_message, no_message_start

            messages_in_batch += 1
            consecutive_no_message = 0
            no_message_start = None

        return messages_in_batch, consecutive_no_message, no_message_start

    async def _receive_timeout_mode(
        self, batch_remaining: int, no_message_start: float | None
    ) -> tuple[int, int, float | None]:
        """Receive messages using recv with timeout mode.

        Returns (messages_in_batch, consecutive_no_message, updated_no_message_start).
        """
        old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
        try:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, self.recv_timeout_ms)
            return await self._receive_with_timeout_loop(batch_remaining, no_message_start)
        finally:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)

    async def _receive_polled_messages(self, batch_remaining: int) -> tuple[int, bool]:
        """Receive all available messages after polling. Returns (count, should_complete).

        ⚠️ PERFORMANCE CRITICAL: This method is in a hot path called for every message batch.
        Message processing logic is INLINED here to avoid function call overhead.
        DO NOT extract message processing into a separate method - it would add overhead
        on the critical path. Profile shows this path handles 100k+ messages per second.
        """
        messages_in_batch = 0
        while messages_in_batch < batch_remaining:
            try:
                _ = self.sub_socket.recv(zmq.NOBLOCK, copy=False)
            except zmq.Again:
                break

            # Process received message
            self._process_received_message()

            # Complete if we've received the adjusted total_count
            if self.total_count > 0 and self.messages_received >= self.total_count:
                await self._actor_complete()
                return messages_in_batch, True

            messages_in_batch += 1

        return messages_in_batch, False

    async def _receive_poll_mode(
        self, batch_remaining: int, no_message_start: float | None
    ) -> tuple[int, int, float | None]:
        """Receive messages using poll mode (poll once, then recv many).

        Returns (messages_in_batch, consecutive_no_message, updated_no_message_start).
        """
        if self.sub_socket.poll(timeout=0, flags=zmq.POLLIN):
            received, should_complete = await self._receive_polled_messages(batch_remaining)
            if should_complete:
                return received, 0, no_message_start
            return received, 0, None

        consecutive_no_message = 1
        current_time = time.perf_counter()
        should_complete, no_message_start = await self._check_early_completion(
            no_message_start, current_time
        )
        if should_complete:
            return 0, consecutive_no_message, no_message_start

        return 0, consecutive_no_message, no_message_start

    async def _yield_if_needed(self, consecutive_no_message: int, max_consecutive: int) -> int:
        """Yield to event loop if too many consecutive no-message iterations."""
        if consecutive_no_message >= max_consecutive and self._yield_future is not None:
            await self._yield_future
            return 0
        return consecutive_no_message

    async def _receive_batch_by_mode(
        self, batch_remaining: int, no_message_start: float | None
    ) -> tuple[int, int, float | None]:
        """Receive messages using the configured receive mode."""
        if self.recv_mode == "recv_blocking":
            received = await self._receive_blocking_batch(batch_remaining)
            return received, 0, no_message_start
        elif self.recv_mode == "recv_timeout":
            return await self._receive_timeout_mode(batch_remaining, no_message_start)
        else:  # poll mode
            return await self._receive_poll_mode(batch_remaining, no_message_start)

    async def _receive_batch_with_mode(
        self, batch_remaining: int, no_message_start: float | None
    ) -> tuple[int, float | None, bool]:
        """Receive a batch using the configured receive mode.

        Returns (messages_received, updated_no_message_start, should_complete).
        """
        if self.recv_mode == "recv_blocking":
            received = await self._receive_blocking_batch(batch_remaining)
            should_complete = self.total_count > 0 and self.messages_received >= self.total_count
            return received, no_message_start, should_complete
        elif self.recv_mode == "recv_timeout":
            received, no_message_start = await self._receive_timeout_batch(
                batch_remaining, no_message_start
            )
            should_complete = self.total_count > 0 and self.messages_received >= self.total_count
            return received, no_message_start, should_complete
        else:  # poll mode
            received, no_message_start = await self._receive_poll_batch(
                batch_remaining, no_message_start
            )
            should_complete = self.total_count > 0 and self.messages_received >= self.total_count
            return received, no_message_start, should_complete

    def _check_initial_timeout(self, start_time: float | None, timeout_seconds: float) -> bool:
        """Check if initial timeout has been exceeded. Returns True if timeout occurred."""
        if start_time is not None and (time.perf_counter() - start_time) >= timeout_seconds:
            self._handle_receive_timeout()
            return True
        return False

    def _ensure_yield_future(self):
        """Ensure yield future is initialized."""
        if self._self_ref is None:
            self._self_ref = self.self_as()

    async def _receive_batch_loop(
        self,
        batch_remaining: int,
        start_time: float | None,
        timeout_seconds: float,
    ) -> int:
        """Receive messages in batch loop. Returns messages_received."""
        messages_in_batch = 0
        no_message_start = None
        max_consecutive_no_message = 100
        consecutive_no_message = 0

        while messages_in_batch < batch_remaining:
            if self._check_initial_timeout(start_time, timeout_seconds):
                return messages_in_batch

            received, no_message_start, should_complete = await self._receive_batch_with_mode(
                batch_remaining - messages_in_batch, no_message_start
            )
            messages_in_batch += received

            if should_complete:
                await self._actor_complete()
                return messages_in_batch

            if received == 0:
                consecutive_no_message = await self._yield_if_needed(
                    consecutive_no_message, max_consecutive_no_message
                )
                break

        return messages_in_batch

    async def receive_one(self, remaining: int):
        """Receive messages in batches to minimize actor mailbox overhead.

        This is the core benchmark: measure actor mailbox overhead + zmq.recv().
        Each call: receive a BATCH of messages via zmq.recv(), then fire-and-forget self-send.
        Batching reduces actor mailbox dispatches dramatically, improving throughput.
        Compared to baseline: tight loop of zmq.recv() with no actor overhead.

        ⚠️ PERFORMANCE CRITICAL: Uses fire-and-forget recursive pattern for maximum throughput.
        The recursive calls through actor mailbox are efficient because they're async and
        non-blocking. DO NOT change to a single tight loop - it breaks the actor model
        and reduces throughput significantly.
        """
        if remaining <= 0:
            await self._actor_complete()
            return

        batch_remaining = min(self.batch_size, remaining)
        start_time = time.perf_counter() if self.messages_received == 0 else None
        timeout_seconds = float(self.timeout_seconds)

        if self._yield_future is None:
            self._yield_future = asyncio.Future()
            self._yield_future.set_result(None)

        messages_in_batch = await self._receive_batch_loop(
            batch_remaining, start_time, timeout_seconds
        )

        # Fire-and-forget: schedule next batch via actor mailbox
        remaining_after_batch = remaining - messages_in_batch
        if remaining_after_batch > 0:
            # Yield to event loop when no messages received to avoid starving other tasks
            # (e.g., letting the publisher actually send messages)
            if messages_in_batch == 0:
                await asyncio.sleep(0.001)
            self._ensure_yield_future()
            self._self_ref.receive_one(remaining_after_batch)

    def _calculate_timeout_stats(self) -> tuple[float, float]:
        """Calculate throughput stats for timeout scenario."""
        total_elapsed = (time.perf_counter() - self.start_time) if self.start_time else 0.0
        if total_elapsed > 0 and self.messages_received > 0:
            return self._calculate_throughput(self.messages_received, total_elapsed)
        return 0.0, 0.0

    def _send_timeout_stats(self):
        """Send statistics for timeout scenario."""
        end_iso = isoformat_nanos_now()
        avg_msg_per_sec, avg_gb_per_sec = self._calculate_timeout_stats()
        self.send_stats(
            StatsData(
                phase="actor",
                start_iso=self.actor_start_iso or "",
                end_iso=end_iso,
                iteration_count=self.messages_received,
                total_iterations=self.total_count,
                msg_per_sec=avg_msg_per_sec,
                gb_per_sec=avg_gb_per_sec,
                status="error",
                comment=f"timeout at {self.messages_received}/{self.total_count}",
            )
        )

    def _handle_receive_timeout(self):
        """Handle timeout error during message receiving."""
        logger.error(
            f"Timeout after receiving {self.messages_received} messages "
            f"(expected {self.total_count})"
        )
        self._send_timeout_stats()
        self.cleanup(error=True)

    async def _actor_complete(self):
        """Called when actor receiving is complete."""
        # Call on_complete - run in thread to avoid blocking async
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(None, self.on_complete)
        except SystemExit:
            # SystemExit from cleanup() - already handled in cleanup(), just suppress it
            pass

    def _calculate_throughput(
        self, message_count: int, elapsed_seconds: float
    ) -> tuple[float, float]:
        """Calculate message and GB throughput from count and elapsed time."""
        if elapsed_seconds <= 0:
            return 0.0, 0.0
        messages_per_second = message_count / elapsed_seconds
        bytes_per_second = messages_per_second * self.message_bytes
        gigabytes_per_second = bytes_per_second / (1024**3)
        return messages_per_second, gigabytes_per_second

    def _log_baseline_progress(self):
        """Log baseline phase progress statistics."""
        current_time = time.perf_counter()
        elapsed = current_time - self.baseline_start_time
        if elapsed <= 0:
            return

        msg_per_sec, gb_per_sec = self._calculate_throughput(self.baseline_count, elapsed)
        # Use received baseline target count, fall back to actor phase count
        baseline_total = getattr(self, "_baseline_target_count", None)
        if baseline_total is None or baseline_total <= 0:
            baseline_total = (
                self._actor_phase_count if self._actor_phase_count > 0 else self.total_count
            )
        logger.info(
            f"Baseline progress: {self.baseline_count}/{baseline_total} messages | "
            f"{msg_per_sec:.2f} msg/s | {gb_per_sec:.6f} GB/s"
        )

    def _log_actor_progress(self):
        """Log actor phase progress statistics."""
        current_time = time.perf_counter()
        if self.last_measure_time is None:
            self.last_measure_time = self.start_time if self.start_time else current_time

        elapsed = current_time - self.last_measure_time
        messages_in_period = self.messages_received - self.last_measure_count

        if elapsed > 0:
            msg_per_sec, gb_per_sec = self._calculate_throughput(messages_in_period, elapsed)
            logger.info(
                f"Progress: {self.messages_received}/{self.total_count} messages | "
                f"{msg_per_sec:.2f} msg/s | {gb_per_sec:.6f} GB/s"
            )

        self.last_measure_time = current_time
        self.last_measure_count = self.messages_received

    def log_progress(self):
        """Log current throughput statistics."""
        if self.baseline_mode:
            self._log_baseline_progress()
        else:
            self._log_actor_progress()

    def _build_stats_payload(self, stats: StatsData) -> dict:
        """Build stats payload dictionary."""
        # Use iteration_count (actual) for total_messages instead of configured count
        actual_total = stats.iteration_count if stats.iteration_count > 0 else self.total_count
        return {
            "role": "subscriber",
            "pid": os.getpid(),
            "phase": stats.phase,
            "start_iso": stats.start_iso,
            "end_iso": stats.end_iso,
            "message_bytes": self.message_bytes,
            "total_messages": actual_total,
            "transport": self.transport,
            "measure_after": self.measure_after,
            "batch_size": self.batch_size,
            "recv_mode": self.recv_mode,
            "recv_timeout_ms": self.recv_timeout_ms if self.recv_mode == "recv_timeout" else 0,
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
            logger.warning("Logger socket not available, cannot send stats")
            return
        payload = self._build_stats_payload(stats)
        try:
            # Use blocking send to ensure message is delivered
            self.logger_socket.send_json(payload)
            logger.info(
                f"Stats sent to logger: role=subscriber, phase={stats.phase}, "
                f"count={stats.iteration_count}, msg_per_sec={stats.msg_per_sec:.2f}"
            )
        except Exception as e:
            logger.warning(f"Failed to send stats to logger: {e}")

    def _calculate_actor_stats(self) -> tuple[float, float, float]:
        """Calculate actor phase statistics."""
        end_time = time.perf_counter()
        if self.start_time is None:
            logger.error("Actor completion: start_time is None, measurement invalid!")
            self.start_time = time.perf_counter() - 0.001
        total_elapsed = end_time - self.start_time
        if total_elapsed <= 0:
            logger.error(f"Actor completion: invalid elapsed time {total_elapsed}")
            total_elapsed = 0.001
        avg_msg_per_sec = self.messages_received / total_elapsed
        avg_bytes_per_sec = avg_msg_per_sec * self.message_bytes
        avg_gb_per_sec = avg_bytes_per_sec / (1024**3)
        return total_elapsed, avg_msg_per_sec, avg_gb_per_sec

    def _log_actor_completion(
        self, total_elapsed: float, avg_msg_per_sec: float, avg_gb_per_sec: float
    ):
        """Log actor completion statistics."""
        # Store the actual count received in actor phase for baseline comparison
        self._actor_phase_count = self.messages_received

        logger.info("=" * 80)
        logger.info("ACTOR-BASED RECEIVING COMPLETE")
        logger.info(f"Total messages: {self.messages_received}")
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
                iteration_count=self.messages_received,
                total_iterations=self.total_count,
                msg_per_sec=avg_msg_per_sec,
                gb_per_sec=avg_gb_per_sec,
            )
        )

    def _send_actor_complete_ack(self, avg_msg_per_sec: float):
        """Send ACK to publisher with warmup rate."""
        logger.info("Sending actor phase complete ACK to publisher...")
        try:
            warmup_rate = float(avg_msg_per_sec)
            suggested_measure_after = max(1, int(warmup_rate * self.measure_interval_seconds))
            self.measure_after = suggested_measure_after
            try:
                self.trigger_socket.send_json(
                    {
                        "control": "actor_complete",
                        "warmup_rate": warmup_rate,
                        "measure_after": suggested_measure_after,
                    }
                )
            except Exception:
                self.trigger_socket.send(b"ACTOR_COMPLETE")
        except Exception as e:
            logger.warning(f"Failed to send ACTOR_COMPLETE ACK: {e}")

    def on_complete(self):
        """Called when all actor-based messages are received."""
        total_elapsed, avg_msg_per_sec, avg_gb_per_sec = self._calculate_actor_stats()
        self._log_actor_completion(total_elapsed, avg_msg_per_sec, avg_gb_per_sec)
        self._send_actor_complete_ack(avg_msg_per_sec)
        # Note: receive_baseline() is synchronous and will block, but it's called from executor
        # so it won't block the event loop
        self.receive_baseline()

    def _flush_single_message(self) -> bool:
        """Try to flush a single message. Returns True if message was flushed."""
        try:
            _ = self.sub_socket.recv(zmq.NOBLOCK, copy=False)
            return True
        except zmq.Again:
            return False

    def _flush_remaining_messages(self):
        """Flush any remaining messages from ZMQ buffer before baseline starts.

        This ensures warmup messages are not counted in baseline measurements.
        """
        try:
            old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
            self.sub_socket.setsockopt(zmq.RCVTIMEO, 0)  # Non-blocking

            flushed = 0
            while self._flush_single_message():
                flushed += 1

            self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)

            if flushed > 0:
                logger.info(f"Flushed {flushed} leftover messages before baseline phase")
        except Exception as e:
            logger.warning(f"Failed to flush messages: {e}")

    def _initialize_baseline_receive(self):
        """Initialize baseline receive state and signal publisher."""
        logger.info("Waiting for baseline messages...")

        # Flush any remaining warmup/actor messages before starting baseline
        self._flush_remaining_messages()

        self.baseline_mode = True
        self.baseline_count = 0
        self.baseline_start_iso = isoformat_nanos_now()
        self.baseline_start_time = None
        self.baseline_timed_out = False

        try:
            self.trigger_socket.send(b"BASELINE_READY")
        except Exception:
            logger.warning("Failed to send BASELINE_READY trigger; continuing")

    def _set_baseline_timeout(self) -> int:
        """Set shorter timeout for baseline and return old timeout."""
        old_timeout: int = int(self.sub_socket.getsockopt(zmq.RCVTIMEO))
        try:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, 5000)  # 5 second timeout
        except Exception:
            pass
        return old_timeout

    def _receive_auto_baseline(self):
        """Receive messages until timeout (auto-baseline mode)."""
        warmup_count = int(get_env_with_default("PUBSUB_WARMUP_COUNT", "100000"))
        warmup_reported = False

        while True:
            _msg = self.sub_socket.recv(copy=False)
            self._record_baseline_message()

            if not warmup_reported and warmup_count and self.baseline_count >= warmup_count:
                self._send_warmup_complete_ack()
                warmup_reported = True

            if self.baseline_count % self.measure_after == 0:
                self.log_progress()

    def _receive_baseline_blocking(self) -> bool:
        """Receive one message with blocking recv."""
        _ = self.sub_socket.recv(copy=False)
        return True

    def _receive_baseline_with_timeout(self) -> bool:
        """Receive one message with timeout."""
        try:
            old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
            try:
                self.sub_socket.setsockopt(zmq.RCVTIMEO, self.recv_timeout_ms)
                _ = self.sub_socket.recv(copy=False)
                return True
            finally:
                self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)
        except zmq.Again:
            return False

    def _receive_one_baseline_message(self) -> bool:
        """Receive one baseline message using configured receive mode.

        Returns True if message was received, False if timeout/error.
        """
        if self.recv_mode == "recv_timeout":
            return self._receive_baseline_with_timeout()
        return self._receive_baseline_blocking()

    def _parse_baseline_count_message(self, msg: str) -> int | None:
        """Parse baseline count from JSON message. Returns count or None."""
        import json

        try:
            data = json.loads(msg)
            if data.get("control") == "baseline_count":
                count = int(data.get("count", 0))
                logger.info(f"Received baseline count from publisher: {count}")
                return count
        except (json.JSONDecodeError, ValueError) as e:
            logger.debug(f"First baseline message not a control message: {e}")
        return None

    def _receive_baseline_count_from_publisher(self) -> int:
        """Receive baseline count from publisher. Returns count or 0 if not received."""
        old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
        try:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, 2000)  # 2 second timeout
            try:
                msg = self.sub_socket.recv_string()
                count = self._parse_baseline_count_message(msg)
                if count is not None:
                    return count
            except zmq.Again:
                logger.info("No baseline count message received, using default")
            finally:
                self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)
        except Exception as e:
            logger.warning(f"Error receiving baseline count: {e}")
        return 0

    def _receive_fixed_baseline(self):
        """Receive fixed count of baseline messages.

        First tries to receive the count from publisher, falls back to actor phase count.
        """
        # Try to receive count from publisher
        publisher_count = self._receive_baseline_count_from_publisher()

        # Use publisher count if available, otherwise use actor phase count
        if publisher_count > 0:
            baseline_count = publisher_count
            # Store for progress display
            self._baseline_target_count = baseline_count
        else:
            baseline_count = (
                self._actor_phase_count if self._actor_phase_count > 0 else self.total_count
            )
            self._baseline_target_count = baseline_count

        measure_after = self.measure_after
        logger.info(f"Baseline will receive {baseline_count} messages")

        if self.baseline_start_time is None:
            self.baseline_start_time = time.perf_counter()
            self.baseline_start_iso = isoformat_nanos_now()

        while self.baseline_count < baseline_count:
            if not self._receive_one_baseline_message():
                break
            self.baseline_count += 1

            if measure_after > 0 and self.baseline_count % measure_after == 0:
                self.log_progress()

    def _record_baseline_message(self):
        """Record a baseline message and initialize timing if needed."""
        if self.baseline_start_time is None:
            self.baseline_start_time = time.perf_counter()
            self.baseline_start_iso = isoformat_nanos_now()
        self.baseline_count += 1

    def _calculate_warmup_rate(self) -> float:
        """Calculate warmup rate based on elapsed time and messages received."""
        end = time.perf_counter()
        elapsed = end - (self.start_time or end)
        return self.messages_received / elapsed if elapsed > 0 else 0.0

    def _adjust_total_count_from_warmup(self, warmup_rate: float):
        """Adjust total_count based on warmup rate to match publisher's calculation."""
        # Skip adjustment if warmup is disabled
        enable_warmup = get_env_with_default("PUBSUB_ENABLE_WARMUP", "true").lower()
        if enable_warmup == "false":
            return

        if warmup_rate <= 0 or self.total_count <= 0:
            return

        original_count = self.total_count
        # Apply 1.5x factor to lean towards 15 seconds for better measurement accuracy
        target_duration = self.target_seconds * 1.5
        target_messages = int(warmup_rate * target_duration)
        if target_messages > 0:
            self.total_count = target_messages
            logger.info(
                f"Subscriber adjusted count: {original_count} -> "
                f"{self.total_count} messages "
                f"(rate: {warmup_rate:.1f} msg/s, "
                f"target: {target_duration:.1f}s = {self.target_seconds}s × 1.5)"
            )

    def _send_warmup_ack_message(self, warmup_rate: float):
        """Send warmup complete ACK message to publisher."""
        try:
            self.trigger_socket.send_json(
                {
                    "control": "warmup_complete",
                    "warmup_count": self.messages_received,
                    "warmup_rate": warmup_rate,
                }
            )
            logger.info(
                f"Sent warmup_complete ack from actor phase "
                f"(received {self.messages_received} msgs, "
                f"rate={warmup_rate:.1f} msg/s)"
            )
        except Exception:
            self.trigger_socket.send(b"WARMUP_COMPLETE")

    def _send_warmup_ack_from_actor_phase(self):
        """Calculate target count from warmup rate and update total_count."""
        if self._warmup_ack_sent:
            return

        try:
            warmup_rate = self._calculate_warmup_rate()
            self._send_warmup_ack_message(warmup_rate)
            self._warmup_ack_sent = True

            target_count = int(warmup_rate * self.target_seconds * 1.5)
            target_count = max(target_count, self._warmup_count)
            self.total_count = target_count
            self.measure_after = max(1, int(warmup_rate * self.measure_interval_seconds))
            logger.info(f"Target count: {target_count:,} messages")
        except Exception as e:
            logger.warning(f"Failed to send warmup ACK: {e}")

    def _send_warmup_complete_ack(self):
        """Send warmup complete ACK to publisher (legacy - for baseline phase)."""
        try:
            end = time.perf_counter()
            elapsed = end - (self.baseline_start_time or end)
            warmup_rate = self.baseline_count / elapsed if elapsed > 0 else 0.0

            try:
                self.trigger_socket.send_json(
                    {
                        "control": "warmup_complete",
                        "warmup_count": self.baseline_count,
                        "warmup_rate": warmup_rate,
                    }
                )
                logger.info(
                    f"Sent warmup_complete ack "
                    f"(received {self.baseline_count} msgs, "
                    f"rate={warmup_rate:.1f} msg/s)"
                )
            except Exception:
                self.trigger_socket.send(b"WARMUP_COMPLETE")
        except Exception:
            pass

    def receive_baseline(self):
        """Receive baseline messages."""
        self._initialize_baseline_receive()
        old_timeout = self._set_baseline_timeout()

        try:
            if self.total_count == 0:
                self._receive_auto_baseline()
            else:
                self._receive_fixed_baseline()
            self.on_baseline_complete()
        except zmq.Again:
            logger.error(f"Baseline timeout after receiving {self.baseline_count} messages")
            self.baseline_timed_out = True
            self.on_baseline_complete()
        finally:
            try:
                self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)
            except Exception:
                pass

    def _calculate_baseline_stats(self) -> tuple[float, float, float] | None:
        """Calculate baseline phase statistics, return None if no messages."""
        if not (self.baseline_start_time and self.baseline_count > 0):
            return None
        end_time = time.perf_counter()
        total_elapsed = end_time - self.baseline_start_time
        if total_elapsed <= 0:
            logger.error(f"Baseline completion: invalid elapsed time {total_elapsed}")
            total_elapsed = 0.001
        avg_msg_per_sec = self.baseline_count / total_elapsed
        avg_bytes_per_sec = avg_msg_per_sec * self.message_bytes
        avg_gb_per_sec = avg_bytes_per_sec / (1024**3)
        return total_elapsed, avg_msg_per_sec, avg_gb_per_sec

    def _log_baseline_completion(
        self, total_elapsed: float, avg_msg_per_sec: float, avg_gb_per_sec: float
    ):
        """Log baseline completion statistics."""
        logger.info("=" * 80)
        logger.info("BASELINE RECEIVING COMPLETE")
        logger.info(f"Total messages: {self.baseline_count}")
        logger.info(f"Total time: {total_elapsed:.4f} seconds")
        logger.info(f"Average throughput: {avg_msg_per_sec:.2f} msg/s")
        logger.info(f"Average throughput: {avg_gb_per_sec:.6f} GB/s")
        logger.info("=" * 80)

    def _send_baseline_stats(
        self, total_elapsed: float, avg_msg_per_sec: float, avg_gb_per_sec: float
    ):
        """Send baseline statistics."""
        self.baseline_end_iso = isoformat_nanos_now()
        status = "error" if self.baseline_timed_out else "ok"
        comment = "timeout" if self.baseline_timed_out else ""
        # Use actor phase count for total_iterations to ensure fair comparison
        baseline_total = (
            self._actor_phase_count if self._actor_phase_count > 0 else self.total_count
        )
        self.send_stats(
            StatsData(
                phase="baseline",
                start_iso=self.baseline_start_iso or "",
                end_iso=self.baseline_end_iso,
                iteration_count=self.baseline_count,
                total_iterations=baseline_total,
                msg_per_sec=avg_msg_per_sec,
                gb_per_sec=avg_gb_per_sec,
                status=status,
                comment=comment,
            )
        )

    def _handle_baseline_timeout(self):
        """Handle baseline timeout with no messages."""
        self.baseline_end_iso = isoformat_nanos_now()
        # Use actor phase count for total_iterations to ensure fair comparison
        baseline_total = (
            self._actor_phase_count if self._actor_phase_count > 0 else self.total_count
        )
        self.send_stats(
            StatsData(
                phase="baseline",
                start_iso=self.baseline_start_iso or "",
                end_iso=self.baseline_end_iso,
                iteration_count=0,
                total_iterations=baseline_total,
                msg_per_sec=0.0,
                gb_per_sec=0.0,
                status="error",
                comment="timeout with no messages",
            )
        )

    def on_baseline_complete(self):
        """Called when baseline receiving is complete."""
        stats = self._calculate_baseline_stats()
        if stats:
            total_elapsed, avg_msg_per_sec, avg_gb_per_sec = stats
            self._log_baseline_completion(total_elapsed, avg_msg_per_sec, avg_gb_per_sec)
            self._send_baseline_stats(total_elapsed, avg_msg_per_sec, avg_gb_per_sec)
        elif self.baseline_timed_out:
            self._handle_baseline_timeout()

        logger.info("Sending baseline complete ACK to publisher...")
        try:
            self.trigger_socket.send(b"BASELINE_COMPLETE")
        except Exception as e:
            logger.warning(f"Failed to send BASELINE_COMPLETE ACK: {e}")

        self.cleanup(error=False)

    def _close_logger_socket(self):
        """Close logger socket with error handling."""
        if self.logger_socket:
            try:
                self.logger_socket.close()
                time.sleep(0.1)  # Brief delay to ensure message delivery
            except Exception as e:
                logger.warning(f"Error closing logger socket: {e}")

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
        self._close_socket_safely(self.sub_socket)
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
            self.sub_socket = None
            self.trigger_socket = None

    def _signal_completion(self, exit_code: int):
        """Signal completion via shared event."""
        completion_event = getattr(SubscriberActor, "_shared_completion_event", None)
        shared_exit_code = getattr(SubscriberActor, "_shared_exit_code", None)
        if shared_exit_code:
            shared_exit_code[0] = exit_code
        if completion_event:
            completion_event.set()

    def cleanup(self, error=False):
        """Clean up ZMQ resources robustly by destroying context (automatically closes all sockets).

        Context is destroyed only after stats have been sent (blocking sends ensure delivery).
        Logger socket is closed last to ensure stats messages are delivered.
        """
        logger.info("Cleaning up subscriber...")
        self._cleanup_zmq_resources()

        exit_code = 1 if error else 0
        if error:
            logger.error("Subscriber exiting with error")
        else:
            logger.info("Subscriber exiting successfully")

        self._signal_completion(exit_code)
        sys.exit(exit_code)

    def on_stop(self):
        """Called when stopping."""
        self.cleanup()


def main():
    """Main entry point."""
    try:
        logger.info(f"Starting Subscriber (PID: {os.getpid()})")
        # Create actor and stage, run until complete
        exit_code = asyncio.run(_run_subscriber())
        sys.exit(exit_code)

    except KeyboardInterrupt:
        logger.info("Subscriber interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Subscriber error: {e}", exc_info=True)
        sys.exit(1)


async def _run_subscriber():
    """Run the subscriber actor system."""
    stage = LocalStage()
    exit_code = 0
    completion_event = asyncio.Event()
    actor_exit_code = [0]  # Use list to allow modification from nested function

    # Set shared completion event on class BEFORE creating actor
    SubscriberActor._shared_completion_event = completion_event
    SubscriberActor._shared_exit_code = actor_exit_code

    try:
        address = NumericAddress(2)
        definition = Definition("SubscriberActor", address)
        protocol = SubscriberProtocol(SubscriberActor)
        stage.actor_for(protocol, definition)

        # Actor's before_start will set up sockets, send trigger, and start receiving
        # Brief wait to ensure actor is initialized
        await asyncio.sleep(0.5)

        # Wait for completion event (set by cleanup() via executor SystemExit handler)
        # Use timeout based on PUBSUB_TIMEOUT_SECONDS + buffer for baseline phase
        timeout_seconds = float(get_env_with_default("PUBSUB_TIMEOUT_SECONDS", "30"))
        # Add buffer for baseline phase (typically takes similar time as actor phase)
        total_timeout = (timeout_seconds * 2) + 10.0  # 2x timeout + 10s buffer
        try:
            await asyncio.wait_for(completion_event.wait(), timeout=total_timeout)
            exit_code = actor_exit_code[0]
        except TimeoutError:
            logger.error(f"Subscriber timeout after {total_timeout}s waiting for completion")
            exit_code = 1
    except asyncio.CancelledError:
        logger.info("Subscriber actor system cancelled")
        exit_code = 0
    except Exception as e:
        logger.error(f"Subscriber actor system error: {e}", exc_info=True)
        exit_code = 1
    finally:
        await stage.close()

    return exit_code


if __name__ == "__main__":
    main()
