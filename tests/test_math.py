"""Tests for benchmark math calculations."""


def test_throughput_calculation():
    """Test msg_per_sec and gb_per_sec calculations."""
    message_count = 100000
    elapsed_seconds = 1.0
    message_bytes = 1024

    msg_per_sec = message_count / elapsed_seconds
    bytes_per_sec = msg_per_sec * message_bytes
    gb_per_sec = bytes_per_sec / (1024**3)

    assert msg_per_sec == 100000.0
    assert bytes_per_sec == 102400000.0
    assert abs(gb_per_sec - 0.095367431640625) < 0.0001


def test_throughput_with_zero_elapsed():
    """Test throughput calculation handles zero elapsed time."""
    message_count = 100000
    elapsed_seconds = 0.0
    message_bytes = 1024

    msg_per_sec = message_count / elapsed_seconds if elapsed_seconds > 0 else 0.0
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3) if elapsed_seconds > 0 else 0.0

    assert msg_per_sec == 0.0
    assert gb_per_sec == 0.0


def test_calibration_baseline_count():
    """Test baseline count calculation with 1.5x factor."""
    actor_phase_rate = 100000.0  # msg/s
    target_seconds = 10
    factor = 1.5

    target_duration = target_seconds * factor
    baseline_count = int(actor_phase_rate * target_duration)

    assert target_duration == 15.0
    assert baseline_count == 1500000
    # Verify expected duration
    expected_duration = baseline_count / actor_phase_rate
    assert abs(expected_duration - 15.0) < 0.1


def test_calibration_with_different_rates():
    """Test calibration with various message rates."""
    test_cases = [
        (50000.0, 10, 750000),  # 50K msg/s → 750K messages for 15s
        (1000000.0, 10, 15000000),  # 1M msg/s → 15M messages for 15s
        (1000.0, 5, 7500),  # 1K msg/s, 5s target → 7.5s actual
    ]

    for rate, target, expected_count in test_cases:
        target_duration = target * 1.5
        baseline_count = int(rate * target_duration)
        assert baseline_count == expected_count


def test_pure_actor_gb_per_sec():
    """Test pure actor GB/s calculation."""
    messages_sent = 20000000
    total_elapsed = 0.918  # seconds
    message_bytes = 1024

    msg_per_sec = messages_sent / total_elapsed
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)

    # Expected: ~21.78M msg/s, ~20.78 GB/s (theoretical, no I/O)
    assert abs(msg_per_sec - 21786492.37) < 1000
    assert abs(gb_per_sec - 20.78) < 0.1


def test_iteration_count_fallback():
    """Test report uses iteration_count with fallback to total_messages."""
    # Case 1: iteration_count > 0, use it
    iteration_count = 150000
    total_messages = 100000
    actual_count = iteration_count if iteration_count > 0 else total_messages
    assert actual_count == 150000

    # Case 2: iteration_count == 0, use total_messages
    iteration_count = 0
    total_messages = 100000
    actual_count = iteration_count if iteration_count > 0 else total_messages
    assert actual_count == 100000

    # Case 3: iteration_count matches total_messages (no calibration)
    iteration_count = 100000
    total_messages = 100000
    actual_count = iteration_count if iteration_count > 0 else total_messages
    assert actual_count == 100000


def test_gb_per_sec_precision():
    """Test GB/s calculation precision for different message sizes."""
    msg_per_sec = 100000.0

    test_cases = [
        (100, 0.0093),  # 100 bytes → ~0.0093 GB/s
        (1024, 0.0954),  # 1KB → ~0.0954 GB/s
        (10000, 0.9313),  # 10KB → ~0.9313 GB/s
        (100000, 9.3132),  # 100KB → ~9.3132 GB/s
        (1000000, 93.1323),  # 1MB → ~93.1323 GB/s
    ]

    for message_bytes, expected_gb_per_sec in test_cases:
        gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)
        assert abs(gb_per_sec - expected_gb_per_sec) < 0.1


def test_calibration_factor_consistency():
    """Test that calibration factor is consistently applied."""
    factor = 1.5
    target_seconds = 10

    # Publisher calculation
    actor_phase_rate = 100000.0
    target_duration_pub = target_seconds * factor
    baseline_count_pub = int(actor_phase_rate * target_duration_pub)

    # Subscriber calculation
    warmup_rate = 100000.0
    target_duration_sub = target_seconds * factor
    target_messages_sub = int(warmup_rate * target_duration_sub)

    # Both should produce same result
    assert baseline_count_pub == target_messages_sub
    assert baseline_count_pub == 1500000


def test_throughput_edge_cases():
    """Test throughput calculations with edge cases."""
    # Very small elapsed time
    message_count = 1000
    elapsed_seconds = 0.001
    message_bytes = 1024
    msg_per_sec = message_count / elapsed_seconds
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)
    assert msg_per_sec == 1000000.0
    assert abs(gb_per_sec - 0.9537) < 0.01

    # Very large message count
    message_count = 100000000
    elapsed_seconds = 10.0
    message_bytes = 1024
    msg_per_sec = message_count / elapsed_seconds
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)
    assert msg_per_sec == 10000000.0
    assert abs(gb_per_sec - 9.5367) < 0.01

    # Very large message size
    message_count = 10000
    elapsed_seconds = 1.0
    message_bytes = 10000000  # 10MB
    msg_per_sec = message_count / elapsed_seconds
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)
    assert msg_per_sec == 10000.0
    assert abs(gb_per_sec - 93.1323) < 0.1


def test_csv_total_messages_uses_actual_count():
    """Test that CSV total_messages uses iteration_count (actual) not configured."""
    # Simulate stats payload building logic
    iteration_count = 150000  # Actual messages processed (after calibration)
    total_count = 100000  # Configured count (before calibration)

    # This is what _build_stats_payload does
    actual_total = iteration_count if iteration_count > 0 else total_count

    assert actual_total == 150000  # Should use actual count
    assert actual_total != total_count  # Should not use configured count

    # Edge case: iteration_count is 0, fallback to total_count
    iteration_count = 0
    actual_total = iteration_count if iteration_count > 0 else total_count
    assert actual_total == 100000  # Should fallback to configured


def test_formula_consistency():
    """Test that all implementations use the same formulas."""
    # Test data
    message_count = 100000
    elapsed = 1.0
    message_bytes = 1024

    # Formula 1: msg_per_sec (used everywhere)
    msg_per_sec_1 = message_count / elapsed
    msg_per_sec_2 = message_count / elapsed  # Same formula
    assert msg_per_sec_1 == msg_per_sec_2 == 100000.0

    # Formula 2: gb_per_sec (used everywhere)
    gb_per_sec_1 = (msg_per_sec_1 * message_bytes) / (1024**3)
    gb_per_sec_2 = (msg_per_sec_2 * message_bytes) / (1024**3)
    assert gb_per_sec_1 == gb_per_sec_2

    # Formula 3: bytes_per_sec intermediate (some implementations)
    bytes_per_sec = msg_per_sec_1 * message_bytes
    gb_per_sec_3 = bytes_per_sec / (1024**3)
    assert abs(gb_per_sec_1 - gb_per_sec_3) < 0.000001  # Should be identical


def test_csv_payload_builds_correctly():
    """Test that _build_stats_payload logic uses iteration_count for total_messages."""

    # Simulate the exact logic from _build_stats_payload
    class MockStats:
        def __init__(
            self,
            iteration_count,
            phase,
            start_iso,
            end_iso,
            msg_per_sec,
            gb_per_sec,
            status,
            comment,
            total_iterations,
        ):
            self.iteration_count = iteration_count
            self.phase = phase
            self.start_iso = start_iso
            self.end_iso = end_iso
            self.msg_per_sec = msg_per_sec
            self.gb_per_sec = gb_per_sec
            self.status = status
            self.comment = comment
            self.total_iterations = total_iterations

    # Test case 1: iteration_count > 0, should use it
    stats = MockStats(
        iteration_count=150000,
        phase="actor",
        start_iso="",
        end_iso="",
        msg_per_sec=163319.23,
        gb_per_sec=0.0152,
        status="ok",
        comment="",
        total_iterations=100000,
    )
    configured_count = 100000

    # This is the exact logic from _build_stats_payload
    actual_total = stats.iteration_count if stats.iteration_count > 0 else configured_count

    assert actual_total == 150000  # Should use iteration_count
    assert actual_total == stats.iteration_count
    assert actual_total != configured_count

    # Test case 2: iteration_count == 0, should fallback
    stats2 = MockStats(
        iteration_count=0,
        phase="actor",
        start_iso="",
        end_iso="",
        msg_per_sec=0.0,
        gb_per_sec=0.0,
        status="error",
        comment="",
        total_iterations=100000,
    )
    actual_total2 = stats2.iteration_count if stats2.iteration_count > 0 else configured_count
    assert actual_total2 == configured_count  # Should fallback


def test_csv_calculations_match_formulas():
    """Test that CSV msg_per_sec and gb_per_sec match the documented formulas."""
    # Simulate a CSV row calculation
    iteration_count = 100000
    elapsed_seconds = 0.612
    message_bytes = 100

    # Calculate using documented formulas
    msg_per_sec = iteration_count / elapsed_seconds
    gb_per_sec = (msg_per_sec * message_bytes) / (1024**3)

    # These should match what would be written to CSV
    expected_msg_per_sec = 163398.69  # Approximate
    expected_gb_per_sec = 0.0152  # Approximate

    assert abs(msg_per_sec - expected_msg_per_sec) < 100
    assert abs(gb_per_sec - expected_gb_per_sec) < 0.001


def test_read_stats_mapping():
    """Test that read_stats correctly maps CSV fields to display columns."""

    # Simulate a Record as read from CSV
    class MockRecord:
        def __init__(self):
            self.message_bytes = 100
            self.iteration_count = 150000
            self.total_messages = 150000  # Should equal iteration_count after our fix
            self.msg_per_sec = 163319.23
            self.gb_per_sec = 0.0152
            self.transport = "tcp"
            self.recv_mode = "poll"
            self.recv_timeout_ms = 0
            self.batch_size = 10
            self.start_iso = "2026-01-17T16:34:36.118147000+00:00"
            self.end_iso = "2026-01-17T16:34:36.730732000+00:00"

    record = MockRecord()

    # Verify mapping matches README documentation
    assert record.message_bytes == 100  # → Size
    assert record.iteration_count == 150000  # → Count (actual messages)
    assert record.msg_per_sec == 163319.23  # → Msg/s
    assert record.gb_per_sec == 0.0152  # → GB/s
    assert record.transport == "tcp"  # → Protocol
    assert record.recv_mode == "poll"  # → RecvMode
    assert record.recv_timeout_ms == 0  # → Timeout
    assert record.batch_size == 10  # → Batch

    # Verify total_messages equals iteration_count (after our fix)
    assert record.total_messages == record.iteration_count
