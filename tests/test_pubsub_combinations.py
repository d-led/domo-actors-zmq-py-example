"""Unit tests for publisher/subscriber combinations with different receive strategies.

Tests different combinations of:
- Receive strategies: poll, recv_blocking, recv_timeout
- Batched vs non-batched receives
- Blocking vs non-blocking receives
"""

import asyncio

import pytest
import zmq
from domo_actors import Actor, LocalStage
from domo_actors.actors.address import NumericAddress
from domo_actors.actors.definition import Definition
from domo_actors.actors.protocol import Protocol, ProtocolInstantiator

# Shared state for test verification
_test_state: dict = {}


class TestPublisherInstantiator(ProtocolInstantiator):
    """Instantiator for TestPublisherActor."""

    def __init__(self, pub_address: str, message_count: int, message_bytes: int, test_id: str):
        self.pub_address = pub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.test_id = test_id

    def instantiate(self, definition):
        return TestPublisherActor(
            self.pub_address, self.message_count, self.message_bytes, self.test_id
        )


class TestPublisherProtocol(Protocol):
    """Protocol for TestPublisherActor."""

    def __init__(self, pub_address: str, message_count: int, message_bytes: int, test_id: str):
        self.pub_address = pub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.test_id = test_id

    def type(self) -> str:
        return "TestPublisherActor"

    def instantiator(self) -> ProtocolInstantiator:
        return TestPublisherInstantiator(
            self.pub_address, self.message_count, self.message_bytes, self.test_id
        )


class TestPublisherActor(Actor):
    """Simplified publisher actor for testing."""

    def __init__(self, pub_address: str, message_count: int, message_bytes: int, test_id: str):
        super().__init__()
        self.pub_address = pub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.test_id = test_id
        self.context: zmq.Context | None = None
        self.pub_socket: zmq.Socket | None = None
        self.messages_sent = 0
        self.message: bytes | None = None
        self.completion_event: asyncio.Event | None = None

    async def before_start(self):
        """Initialize ZMQ sockets and start publishing."""
        self.context = zmq.Context()
        self.pub_socket = self.context.socket(zmq.PUB)
        # Set LINGER to 0 for fast cleanup - messages in queue will be discarded
        self.pub_socket.setsockopt(zmq.LINGER, 0)
        self.pub_socket.bind(self.pub_address)
        self.message = ("x" * self.message_bytes).encode("utf-8")
        self.completion_event = asyncio.Event()

        # Initialize test state
        _test_state[f"{self.test_id}_publisher_sent"] = 0
        _test_state[f"{self.test_id}_publisher_complete"] = asyncio.Event()

        # Wait a bit for subscriber to connect (ZMQ PUB/SUB needs time for subscription)
        await asyncio.sleep(0.1)

        # Start publishing in batches
        self_ref = self.self_as()
        self_ref.publish_batch(self.message_count)

    async def publish_batch(self, total: int):
        """Publish messages in batches to avoid overwhelming the system."""
        batch_size = 10
        remaining = total

        while remaining > 0:
            batch = min(batch_size, remaining)
            for _ in range(batch):
                if self.pub_socket and self.message:
                    try:
                        msg_view = memoryview(self.message)
                        self.pub_socket.send(msg_view, copy=False, flags=zmq.NOBLOCK)
                        self.messages_sent += 1
                    except zmq.Again:
                        # Send buffer full, yield and retry
                        await asyncio.sleep(0.001)
                        try:
                            self.pub_socket.send(msg_view, copy=False)
                            self.messages_sent += 1
                        except Exception:
                            pass
                    except Exception:
                        pass

            remaining -= batch

            # Yield to event loop between batches
            if remaining > 0:
                await asyncio.sleep(0.001)
                # Schedule next batch
                self_ref = self.self_as()
                self_ref.publish_batch(remaining)
                return

        # All messages sent
        _test_state[f"{self.test_id}_publisher_sent"] = self.messages_sent
        _test_state[f"{self.test_id}_publisher_complete"].set()
        if self.completion_event:
            self.completion_event.set()

    async def wait_for_completion(self, timeout: float = 5.0):
        """Wait for publishing to complete."""
        if self.completion_event:
            await asyncio.wait_for(self.completion_event.wait(), timeout=timeout)

    def cleanup(self):
        """Clean up ZMQ resources robustly by destroying context (automatically closes all sockets).

        Uses context.destroy() which automatically closes all sockets, preventing hangs.
        Falls back to context.term() if destroy() is not available (pyzmq < 24).
        """
        # Cancel any pending operations
        if self.completion_event:
            self.completion_event.set()  # Unblock any waiters

        if self.context:
            try:
                # Prefer destroy() - it automatically closes all sockets (pyzmq >= 24)
                # This is the safe way to clean up and prevents hangs from unclosed sockets
                if hasattr(self.context, "destroy"):
                    self.context.destroy(linger=0)
                else:
                    # Fallback for older pyzmq versions: manually close socket then term
                    if self.pub_socket:
                        try:
                            self.pub_socket.setsockopt(zmq.LINGER, 0)
                            self.pub_socket.close()
                        except Exception:
                            pass
                    self.context.term()
            except Exception:
                # Final fallback: try term() directly
                try:
                    self.context.term()
                except Exception:
                    pass
            finally:
                self.context = None
                self.pub_socket = None

    async def before_stop(self):
        """Called when actor stops - ensure cleanup happens."""
        # Cleanup is synchronous and safe
        self.cleanup()


class TestSubscriberInstantiator(ProtocolInstantiator):
    """Instantiator for TestSubscriberActor."""

    def __init__(
        self,
        sub_address: str,
        message_count: int,
        message_bytes: int,
        recv_mode: str,
        batch_size: int,
        recv_timeout_ms: int,
        test_id: str,
    ):
        self.sub_address = sub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.recv_mode = recv_mode
        self.batch_size = batch_size
        self.recv_timeout_ms = recv_timeout_ms
        self.test_id = test_id

    def instantiate(self, definition):
        return TestSubscriberActor(
            self.sub_address,
            self.message_count,
            self.message_bytes,
            self.recv_mode,
            self.batch_size,
            self.recv_timeout_ms,
            self.test_id,
        )


class TestSubscriberProtocol(Protocol):
    """Protocol for TestSubscriberActor."""

    def __init__(
        self,
        sub_address: str,
        message_count: int,
        message_bytes: int,
        recv_mode: str = "poll",
        batch_size: int = 1,
        recv_timeout_ms: int = 10,
        test_id: str = "default",
    ):
        self.sub_address = sub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.recv_mode = recv_mode
        self.batch_size = batch_size
        self.recv_timeout_ms = recv_timeout_ms
        self.test_id = test_id

    def type(self) -> str:
        return "TestSubscriberActor"

    def instantiator(self) -> ProtocolInstantiator:
        return TestSubscriberInstantiator(
            self.sub_address,
            self.message_count,
            self.message_bytes,
            self.recv_mode,
            self.batch_size,
            self.recv_timeout_ms,
            self.test_id,
        )


class TestSubscriberActor(Actor):
    """Simplified subscriber actor for testing different receive strategies."""

    def __init__(
        self,
        sub_address: str,
        message_count: int,
        message_bytes: int,
        recv_mode: str,
        batch_size: int,
        recv_timeout_ms: int,
        test_id: str,
    ):
        super().__init__()
        self.sub_address = sub_address
        self.message_count = message_count
        self.message_bytes = message_bytes
        self.recv_mode = recv_mode
        self.batch_size = batch_size
        self.recv_timeout_ms = recv_timeout_ms
        self.test_id = test_id
        self.context: zmq.Context | None = None
        self.sub_socket: zmq.Socket | None = None
        self.messages_received = 0
        self.completion_event: asyncio.Event | None = None
        self._self_ref = None
        self._consecutive_empty_polls = 0  # Track consecutive polls with no messages

    async def before_start(self):
        """Initialize ZMQ sockets and start receiving."""
        self.context = zmq.Context()
        self.sub_socket = self.context.socket(zmq.SUB)
        self.sub_socket.setsockopt(zmq.SUBSCRIBE, b"")
        # Set LINGER to 0 for fast cleanup - messages in queue will be discarded
        self.sub_socket.setsockopt(zmq.LINGER, 0)
        self.sub_socket.setsockopt(zmq.RCVHWM, 1000000)
        self.sub_socket.connect(self.sub_address)
        self.completion_event = asyncio.Event()

        # Initialize test state
        _test_state[f"{self.test_id}_subscriber_received"] = 0
        _test_state[f"{self.test_id}_subscriber_complete"] = asyncio.Event()

        # Give connection time to establish (ZMQ needs time for subscription to propagate)
        await asyncio.sleep(0.1)

        # Start receiving
        self._self_ref = self.self_as()
        self._self_ref.receive_one(self.message_count)

    async def receive_one(self, remaining: int):
        """Receive messages in batches using configured receive mode."""
        if remaining <= 0:
            _test_state[f"{self.test_id}_subscriber_received"] = self.messages_received
            _test_state[f"{self.test_id}_subscriber_complete"].set()
            if self.completion_event:
                self.completion_event.set()
            return

        batch_remaining = min(self.batch_size, remaining)
        messages_in_batch = 0

        if self.recv_mode == "recv_blocking":
            messages_in_batch = await self._receive_blocking_batch(batch_remaining)
        elif self.recv_mode == "recv_timeout":
            messages_in_batch = await self._receive_timeout_batch(batch_remaining)
        else:  # poll mode
            messages_in_batch = await self._receive_poll_batch(batch_remaining)

        if self.messages_received >= self.message_count:
            _test_state[f"{self.test_id}_subscriber_received"] = self.messages_received
            _test_state[f"{self.test_id}_subscriber_complete"].set()
            if self.completion_event:
                self.completion_event.set()
            return

        remaining_after_batch = remaining - messages_in_batch
        if remaining_after_batch > 0:
            # If we received messages, reset empty poll counter and continue
            if messages_in_batch > 0:
                self._consecutive_empty_polls = 0
            else:
                # No messages received - increment counter
                self._consecutive_empty_polls += 1
                # If we've polled many times with no messages, wait longer
                # This handles cases where publisher is sending slowly
                if self._consecutive_empty_polls > 3:
                    await asyncio.sleep(0.01)  # Longer wait if consistently empty
                else:
                    await asyncio.sleep(0.002)  # Short yield to allow messages to arrive

                # Safety check: if we've been polling for a while with no progress,
                # check if publisher has completed and we've received all expected messages
                # Use a threshold that scales with batch_size (smaller batches need more tolerance)
                # For batch_size=1, use higher threshold (5) since each message is separate
                # For larger batches, use moderate threshold (5) to avoid premature completion
                threshold = 5
                if self._consecutive_empty_polls >= threshold:
                    # Check if publisher is done - if so, verify we got the messages
                    if f"{self.test_id}_publisher_complete" in _test_state:
                        publisher_complete = _test_state[f"{self.test_id}_publisher_complete"]
                        if publisher_complete.is_set():
                            # Publisher is done - check if we received all messages
                            publisher_sent = _test_state.get(f"{self.test_id}_publisher_sent", 0)
                            # Check if we received all messages (exact match required)
                            if (
                                self.messages_received >= publisher_sent
                                or self.messages_received >= self.message_count
                            ):
                                # We received all available messages
                                _test_state[f"{self.test_id}_subscriber_received"] = (
                                    self.messages_received
                                )
                                _test_state[f"{self.test_id}_subscriber_complete"].set()
                                if self.completion_event:
                                    self.completion_event.set()
                                return

            if self._self_ref is None:
                self._self_ref = self.self_as()
            # Always recurse with remaining count (will be same if no messages received)
            self._self_ref.receive_one(remaining_after_batch)

    async def _receive_blocking_batch(self, batch_size: int) -> int:
        """Receive a batch using blocking recv with periodic yielding."""
        messages_received = 0
        old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
        try:
            # Set a short timeout to avoid blocking the event loop
            self.sub_socket.setsockopt(zmq.RCVTIMEO, 10)  # 10ms timeout
            while messages_received < batch_size:
                if self.messages_received >= self.message_count:
                    break
                try:
                    _ = self.sub_socket.recv(copy=False)
                    self.messages_received += 1
                    messages_received += 1
                except zmq.Again:
                    # Timeout - yield to event loop before retrying
                    await asyncio.sleep(0.001)
                    # Check one more time with poll
                    if not self.sub_socket.poll(timeout=0, flags=zmq.POLLIN):
                        break
        finally:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)
        return messages_received

    async def _receive_timeout_batch(self, batch_size: int) -> int:
        """Receive a batch using recv with timeout."""
        old_timeout = self.sub_socket.getsockopt(zmq.RCVTIMEO)
        try:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, self.recv_timeout_ms)
            messages_received = 0
            consecutive_timeouts = 0
            while messages_received < batch_size:
                if self.messages_received >= self.message_count:
                    break
                try:
                    _ = self.sub_socket.recv(copy=False)
                    self.messages_received += 1
                    messages_received += 1
                    consecutive_timeouts = 0  # Reset on success
                except zmq.Again:
                    # Timeout - if we've had many consecutive timeouts, break early
                    consecutive_timeouts += 1
                    if consecutive_timeouts > 3:
                        break
                    await asyncio.sleep(0.001)
            return messages_received
        finally:
            self.sub_socket.setsockopt(zmq.RCVTIMEO, old_timeout)

    async def _receive_poll_batch(self, batch_size: int) -> int:
        """Receive a batch using poll + non-blocking recv."""
        messages_received = 0
        # Poll with a small timeout to avoid busy-waiting
        if self.sub_socket.poll(timeout=0, flags=zmq.POLLIN):
            while messages_received < batch_size:
                if self.messages_received >= self.message_count:
                    break
                try:
                    _ = self.sub_socket.recv(zmq.NOBLOCK, copy=False)
                    self.messages_received += 1
                    messages_received += 1
                except zmq.Again:
                    # No more messages available right now
                    break
        return messages_received

    async def wait_for_completion(self, timeout: float = 5.0):
        """Wait for receiving to complete."""
        if self.completion_event:
            await asyncio.wait_for(self.completion_event.wait(), timeout=timeout)

    def cleanup(self):
        """Clean up ZMQ resources robustly by destroying context (automatically closes all sockets).

        Uses context.destroy() which automatically closes all sockets, preventing hangs.
        Falls back to context.term() if destroy() is not available (pyzmq < 24).
        """
        # Cancel any pending operations
        if self.completion_event:
            self.completion_event.set()  # Unblock any waiters

        if self.context:
            try:
                # Prefer destroy() - it automatically closes all sockets (pyzmq >= 24)
                # This is the safe way to clean up and prevents hangs from unclosed sockets
                if hasattr(self.context, "destroy"):
                    self.context.destroy(linger=0)
                else:
                    # Fallback for older pyzmq versions: manually close socket then term
                    if self.sub_socket:
                        try:
                            self.sub_socket.setsockopt(zmq.LINGER, 0)
                            self.sub_socket.close()
                        except Exception:
                            pass
                    self.context.term()
            except Exception:
                # Final fallback: try term() directly
                try:
                    self.context.term()
                except Exception:
                    pass
            finally:
                self.context = None
                self.sub_socket = None

    async def before_stop(self):
        """Called when actor stops - ensure cleanup happens."""
        # Cleanup is synchronous and safe
        self.cleanup()


@pytest.fixture
def stage():
    """Create a fresh stage for each test."""
    s = LocalStage()
    yield s
    try:
        # Close stage - this will trigger before_stop on all actors
        asyncio.run(s.close())
    except Exception:
        pass
    # Brief wait for ZMQ context termination to complete
    import time

    time.sleep(0.01)  # Reduced delay - context.term() is fast with LINGER=0


async def wait_for_actor_initialization(test_id: str, timeout: float = 1.0):
    """Wait for both publisher and subscriber to initialize their test state."""
    start_time = asyncio.get_event_loop().time()
    while (asyncio.get_event_loop().time() - start_time) < timeout:
        if (
            f"{test_id}_publisher_complete" in _test_state
            and f"{test_id}_subscriber_complete" in _test_state
        ):
            return
        await asyncio.sleep(0.01)
    # If not initialized, create the events to avoid KeyError
    if f"{test_id}_publisher_complete" not in _test_state:
        _test_state[f"{test_id}_publisher_complete"] = asyncio.Event()
        _test_state[f"{test_id}_publisher_sent"] = 0
    if f"{test_id}_subscriber_complete" not in _test_state:
        _test_state[f"{test_id}_subscriber_complete"] = asyncio.Event()
        _test_state[f"{test_id}_subscriber_received"] = 0


@pytest.fixture(autouse=True)
def clear_test_state():
    """Clear test state before each test."""
    _test_state.clear()
    yield
    _test_state.clear()


@pytest.mark.asyncio
async def test_publisher_subscriber_poll_mode(stage):
    """Test publisher with subscriber using poll mode (non-blocking)."""
    test_id = "poll_mode"
    pub_address = "tcp://127.0.0.1:5557"
    message_count = 20
    message_bytes = 1024

    # Create subscriber first so it's ready when publisher starts
    sub_protocol = TestSubscriberProtocol(
        pub_address, message_count, message_bytes, recv_mode="poll", batch_size=10, test_id=test_id
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(2))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher (it will wait for subscriber to be ready)
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(1))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize and give time for publishing to start
    await wait_for_actor_initialization(test_id)
    await asyncio.sleep(0.1)  # Give time for publishing to start

    # Wait for both to complete
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give a bit more time for state to be updated
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_blocking_mode(stage):
    """Test publisher with subscriber using blocking recv mode."""
    test_id = "blocking_mode"
    pub_address = "tcp://127.0.0.1:5558"
    message_count = 20
    message_bytes = 1024

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="recv_blocking",
        batch_size=10,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(4))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(3))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    # Wait for completion
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give time for state updates
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_timeout_mode(stage):
    """Test publisher with subscriber using timeout recv mode."""
    test_id = "timeout_mode"
    pub_address = "tcp://127.0.0.1:5559"
    message_count = 20
    message_bytes = 1024

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="recv_timeout",
        batch_size=10,
        recv_timeout_ms=10,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(6))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(5))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    # Wait for completion
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give time for state updates
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_batched_receives(stage):
    """Test publisher with subscriber using batched receives."""
    test_id = "batched"
    pub_address = "tcp://127.0.0.1:5560"
    message_count = 10  # Reduced further to speed up test
    message_bytes = 512
    batch_size = 5

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="poll",
        batch_size=batch_size,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(8))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(7))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    # Wait for completion
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give time for state updates
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_single_message_batches(stage):
    """Test publisher with subscriber using single message batches (no batching)."""
    test_id = "single_batch"
    pub_address = "tcp://127.0.0.1:5561"
    message_count = 10
    message_bytes = 256
    batch_size = 1

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="poll",
        batch_size=batch_size,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(10))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(9))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    # Wait for completion
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give time for state updates
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_large_messages(stage):
    """Test publisher with subscriber handling large messages."""
    test_id = "large_messages"
    pub_address = "tcp://127.0.0.1:5562"
    message_count = 10
    message_bytes = 64 * 1024  # 64KB messages

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="poll",
        batch_size=5,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(12))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(11))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    # Wait for completion
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=5.0)
    await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=5.0)

    # Give time for state updates
    await asyncio.sleep(0.01)

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count


@pytest.mark.asyncio
async def test_publisher_subscriber_all_modes_comparison(stage):
    """Test publisher with subscribers using all three receive modes."""
    message_count = 10
    message_bytes = 1024

    # Test all three modes - use different ports for each to avoid conflicts
    modes = ["poll", "recv_blocking", "recv_timeout"]
    base_port = 5563
    for idx, mode in enumerate(modes):
        test_id = f"mode_{mode}"
        pub_address = f"tcp://127.0.0.1:{base_port + idx}"

        # Create subscriber first
        sub_protocol = TestSubscriberProtocol(
            pub_address,
            message_count,
            message_bytes,
            recv_mode=mode,
            batch_size=10,
            recv_timeout_ms=10,
            test_id=test_id,
        )
        sub_definition = Definition(f"TestSubscriber_{mode}", NumericAddress(20 + idx))
        stage.actor_for(sub_protocol, sub_definition)

        await asyncio.sleep(0.1)

        # Create publisher
        pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
        pub_definition = Definition(f"TestPublisher_{mode}", NumericAddress(30 + idx))
        stage.actor_for(pub_protocol, pub_definition)

        # Wait for actors to initialize
        await wait_for_actor_initialization(test_id)

        # Wait for completion
        await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=15.0)
        await asyncio.wait_for(_test_state[f"{test_id}_publisher_complete"].wait(), timeout=15.0)

        # Give time for state updates
        await asyncio.sleep(0.1)

        # Verify all messages received
        assert _test_state[f"{test_id}_subscriber_received"] == message_count, (
            f"Mode {mode} failed: expected {message_count}, "
            f"got {_test_state[f'{test_id}_subscriber_received']}"
        )
        assert _test_state[f"{test_id}_publisher_sent"] == message_count

        # Clean up state for next iteration
        await asyncio.sleep(0.05)  # Give time for cleanup


@pytest.mark.asyncio
@pytest.mark.skip(reason="don't do performance testing while unit testing")
async def test_publisher_subscriber_high_throughput(stage):
    """Test publisher with subscriber under high message throughput."""
    test_id = "high_throughput"
    pub_address = "tcp://127.0.0.1:5564"
    message_count = 100
    message_bytes = 1024
    batch_size = 20

    # Create subscriber first
    sub_protocol = TestSubscriberProtocol(
        pub_address,
        message_count,
        message_bytes,
        recv_mode="poll",
        batch_size=batch_size,
        test_id=test_id,
    )
    sub_definition = Definition("TestSubscriber", NumericAddress(16))
    stage.actor_for(sub_protocol, sub_definition)

    await asyncio.sleep(0.1)

    # Create publisher
    pub_protocol = TestPublisherProtocol(pub_address, message_count, message_bytes, test_id)
    pub_definition = Definition("TestPublisher", NumericAddress(15))
    stage.actor_for(pub_protocol, pub_definition)

    # Wait for actors to initialize
    await wait_for_actor_initialization(test_id)

    import time

    start_time = time.perf_counter()
    await asyncio.wait_for(_test_state[f"{test_id}_subscriber_complete"].wait(), timeout=10.0)
    elapsed = time.perf_counter() - start_time

    # Verify all messages received
    assert _test_state[f"{test_id}_subscriber_received"] == message_count
    assert _test_state[f"{test_id}_publisher_sent"] == message_count

    # Verify reasonable throughput (at least 1000 msg/s)
    throughput = message_count / elapsed if elapsed > 0 else 0
    assert throughput > 1000, f"Throughput too low: {throughput:.2f} msg/s"
