#!/usr/bin/env python3
"""Test suite for timestamp generation across all modules."""
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from logger.main import isoformat_nanos_now as logger_isoformat
from publisher.main import isoformat_nanos_now as pub_isoformat
from subscriber.main import isoformat_nanos_now as sub_isoformat


def test_isoformat_nanos_now():
    """Test that nanosecond timestamp generation works and follows ISO-8601 format."""
    for module_name, func in [
        ("logger", logger_isoformat),
        ("publisher", pub_isoformat),
        ("subscriber", sub_isoformat),
    ]:
        ts = func()
        print(f"✓ {module_name}: {ts}")

        # Validate format: YYYY-MM-DDTHH:MM:SS.NNNNNNNNN+00:00
        assert ts.count("T") == 1, f"{module_name}: Missing 'T' separator"
        assert ts.count("+") == 1, f"{module_name}: Missing '+' timezone offset"
        assert ts.endswith("+00:00"), f"{module_name}: Must end with '+00:00'"

        # Extract nanosecond part
        iso_date_time, tz = ts.rsplit("+", 1)
        date_part, time_part = iso_date_time.split("T")
        sec, nanos = time_part.split(".")

        # Validate nanoseconds are 9 digits
        assert len(nanos) == 9, f"{module_name}: Nanoseconds must be 9 digits, got {len(nanos)}"
        assert nanos.isdigit(), f"{module_name}: Nanoseconds must be all digits"

        # Validate date format
        assert len(date_part) == 10, f"{module_name}: Date must be YYYY-MM-DD"
        assert date_part.count("-") == 2, f"{module_name}: Date must have 2 hyphens"

        # Validate time format
        assert sec.count(":") == 2, f"{module_name}: Time must have HH:MM:SS"

        print(f"  Date: {date_part}, Time: {sec}, Nanos: {nanos}")


def test_no_isoformat_with_timespec():
    """Scan all Python files for forbidden isoformat(timespec=...) pattern."""
    src_dir = Path(__file__).parent.parent / "src"
    forbidden_pattern = "isoformat(timespec"

    issues = []
    for py_file in src_dir.rglob("*.py"):
        content = py_file.read_text()
        if forbidden_pattern in content:
            for i, line in enumerate(content.splitlines(), 1):
                if forbidden_pattern in line:
                    issues.append(f"{py_file}:{i}: {line.strip()}")

    assert not issues, "Found forbidden isoformat(timespec=...) calls:\n" + "\n".join(issues)
    print("✓ No forbidden isoformat(timespec=...) patterns found")


def test_datetime_imports():
    """Ensure all modules import UTC from datetime, not timezone."""
    src_dir = Path(__file__).parent.parent / "src"
    issues = []

    for py_file in src_dir.rglob("*.py"):
        content = py_file.read_text()
        # Check for old-style timezone.utc
        if "timezone.utc" in content and "from datetime import" in content:
            if (
                "UTC" not in content
                or "from datetime import" not in content.split("timezone.utc")[0]
            ):
                issues.append(f"{py_file}: Uses timezone.utc instead of UTC")

    assert not issues, "Found datetime import issues:\n" + "\n".join(issues)
    print("✓ All modules use UTC correctly")


if __name__ == "__main__":
    try:
        test_isoformat_nanos_now()
        print()
        test_no_isoformat_with_timespec()
        print()
        test_datetime_imports()
        print()
        print("=" * 60)
        print("ALL TIMESTAMP TESTS PASSED ✓")
        print("=" * 60)
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ UNEXPECTED ERROR: {e}")
        import traceback

        traceback.print_exc()
        sys.exit(1)
