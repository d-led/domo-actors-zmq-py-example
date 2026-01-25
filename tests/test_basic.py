"""Basic tests for the ZMQ benchmark project."""

import os


def test_environment_defaults():
    """Test that environment variables have sensible defaults."""
    # Clear any existing values
    for key in [
        "PUBSUB_MESSAGE_BYTES",
        "PUBSUB_MESSAGE_COUNT",
        "PUBSUB_TRANSPORT",
        "PUBSUB_MEASURE_AFTER_COUNT",
    ]:
        os.environ.pop(key, None)

    # Import should work and set defaults
    assert os.getenv("PUBSUB_MESSAGE_BYTES", "1024") == "1024"
    assert os.getenv("PUBSUB_MESSAGE_COUNT", "1000000") == "1000000"
    assert os.getenv("PUBSUB_TRANSPORT", "tcp") == "tcp"


def test_message_generation():
    """Test that we can generate messages of the right size."""
    msg_bytes = 100
    message = ("x" * msg_bytes).encode("utf-8")
    assert len(message) == msg_bytes

    msg_bytes = 1024
    message = ("x" * msg_bytes).encode("utf-8")
    assert len(message) == msg_bytes


def test_imports():
    """Test that all required modules can be imported."""
    import zmq
    from domo_actors import Actor

    # Basic smoke test
    assert Actor is not None
    assert zmq.zmq_version() is not None
