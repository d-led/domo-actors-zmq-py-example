#!/usr/bin/env python3
"""
Parse receiver_stats.csv and publisher_stats.csv; report top 5 by GB/s and msg/s.
Split by phase (baseline vs actor).
"""
import csv
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import List

from rich.console import Console
from rich.table import Table


@dataclass
class Record:
    role: str
    phase: str
    message_bytes: int
    total_messages: int
    transport: str
    msg_per_sec: float
    gb_per_sec: float
    status: str
    iteration_count: int
    total_iterations: int
    batch_size: int = 0  # Default to 0 for records without batch_size (e.g., publisher, old records)
    measure_after: int = 0  # Number of messages between progress logs
    start_iso: str = ""
    end_iso: str = ""
    comment: str = ""
    recv_mode: str = ""  # Receive mode: poll, recv_blocking, recv_timeout
    recv_timeout_ms: int = 0  # Timeout in milliseconds (only used when recv_mode == "recv_timeout")


@dataclass
class PureActorRecord:
    pid: int
    start_iso: str
    end_iso: str
    message_bytes: int
    total_messages: int
    batch_size: int
    measure_after: int
    total_time: float
    msg_per_sec: float
    gb_per_sec: float
    status: str


def read_csv(file_path: str) -> List[Record]:
    """Read CSV and parse into Record objects."""
    records = []
    if not os.path.exists(file_path):
        return records

    try:
        with open(file_path, "r", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                try:
                    # Handle batch_size - may be missing in old records or publisher records
                    batch_size_str = row.get("batch_size", "0")
                    batch_size = int(batch_size_str) if batch_size_str and batch_size_str.strip() else 0
                    
                    # Handle measure_after - number of messages between progress logs
                    measure_after_str = row.get("measure_after", "0")
                    measure_after = int(measure_after_str) if measure_after_str and measure_after_str.strip() else 0
                    
                    # Handle recv_mode and recv_timeout_ms (only for subscriber records)
                    recv_mode = row.get("recv_mode", "")
                    recv_timeout_str = row.get("recv_timeout_ms", "0")
                    recv_timeout_ms = int(recv_timeout_str) if recv_timeout_str and recv_timeout_str.strip() else 0
                    
                    records.append(
                        Record(
                            role=row.get("role", ""),
                            phase=row.get("phase", ""),
                            message_bytes=int(row.get("message_bytes", 0)),
                            total_messages=int(row.get("total_messages", 0)),
                            transport=row.get("transport", ""),
                            msg_per_sec=float(row.get("msg_per_sec", 0)),
                            gb_per_sec=float(row.get("gb_per_sec", 0)),
                            status=row.get("status", ""),
                            iteration_count=int(row.get("iteration_count", 0)),
                            total_iterations=int(row.get("total_iterations", 0)),
                            batch_size=batch_size,
                            measure_after=measure_after,
                            start_iso=row.get("start_iso", ""),
                            end_iso=row.get("end_iso", ""),
                            comment=row.get("comment", ""),
                            recv_mode=recv_mode,
                            recv_timeout_ms=recv_timeout_ms,
                        )
                    )
                except (ValueError, KeyError):
                    pass
    except Exception as e:
        print(f"Error reading {file_path}: {e}", file=sys.stderr)

    return records


def read_pure_actor_csv(file_path: str) -> List[PureActorRecord]:
    """Read pure actor CSV and parse into PureActorRecord objects."""
    records = []
    if not os.path.exists(file_path):
        return records

    try:
        with open(file_path, "r", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                try:
                    # Handle old CSV files that might not have message_bytes and batch_size
                    message_bytes_str = row.get("message_bytes", "0")
                    message_bytes = int(message_bytes_str) if message_bytes_str and message_bytes_str.strip() else 0
                    batch_size_str = row.get("batch_size", "0")
                    batch_size = int(batch_size_str) if batch_size_str and batch_size_str.strip() else 0
                    
                    records.append(
                        PureActorRecord(
                            pid=int(row.get("pid", 0)),
                            start_iso=row.get("start_iso", ""),
                            end_iso=row.get("end_iso", ""),
                            message_bytes=message_bytes,
                            total_messages=int(row.get("total_messages", 0)),
                            batch_size=batch_size,
                            measure_after=int(row.get("measure_after", 0)),
                            total_time=float(row.get("total_time", 0)),
                            msg_per_sec=float(row.get("msg_per_sec", 0)),
                            gb_per_sec=float(row.get("gb_per_sec", 0)),
                            status=row.get("status", ""),
                        )
                    )
                except (ValueError, KeyError):
                    pass
    except Exception as e:
        print(f"Error reading {file_path}: {e}", file=sys.stderr)

    return records


def format_msg_size(msg_bytes: int) -> str:
    """Format message size for readability."""
    if msg_bytes >= 1_000_000:
        return f"{msg_bytes // 1_000_000}MB"
    elif msg_bytes >= 1_000:
        return f"{msg_bytes // 1_000}KB"
    else:
        return f"{msg_bytes}B"


def format_count(n: int) -> str:
    """Format count in millions."""
    if n >= 1_000_000:
        return f"{n // 1_000_000}M"
    elif n >= 1_000:
        return f"{n // 1_000}K"
    else:
        return str(n)


def calculate_duration_ms(start_iso: str, end_iso: str) -> float:
    """Calculate duration in milliseconds from ISO timestamps."""
    try:
        start = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
        end = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
        return (end - start).total_seconds() * 1000
    except (ValueError, AttributeError):
        return 0.0


def format_duration(duration_ms: float) -> str:
    """Format duration for readability."""
    if duration_ms >= 1000:
        return f"{duration_ms / 1000:.1f}s"
    else:
        return f"{duration_ms:.0f}ms"


def format_throughput(val: float) -> str:
    """Format throughput numbers compactly."""
    if val >= 1_000_000:
        return f"{val / 1_000_000:.2f}M"
    elif val >= 1_000:
        return f"{val / 1_000:.1f}K"
    else:
        return f"{val:.1f}"


def format_gb_per_sec(val: float) -> str:
    """Format GB/s with appropriate precision."""
    if val >= 1.0:
        return f"{val:.2f}"
    elif val >= 0.1:
        return f"{val:.3f}"
    elif val >= 0.01:
        return f"{val:.4f}"
    else:
        return f"{val:.6f}"


def build_table(title: str, records: List[Record], sort_key: str, n: int = 5) -> Table:
    """Build a rich Table for the given records."""
    table = Table(title=title, show_header=True, header_style="bold")
    table.add_column("#", style="dim")
    table.add_column("Size")
    table.add_column("Count")
    table.add_column("Protocol")
    table.add_column("RecvMode")
    table.add_column("Timeout", justify="right")
    table.add_column("Batch", justify="right")
    table.add_column("Measure After", justify="right")
    table.add_column("Total Time")
    table.add_column("GB/s", justify="right")
    table.add_column("Msg/s", justify="right")

    key_fn = (lambda x: x.gb_per_sec) if sort_key == "gb_per_sec" else (lambda x: x.msg_per_sec)
    top = sorted(records, key=key_fn, reverse=True)[:n]

    for i, r in enumerate(top, 1):
        duration_ms = calculate_duration_ms(r.start_iso, r.end_iso)
        batch_str = str(r.batch_size) if r.batch_size > 0 else "-"
        measure_str = format_count(r.measure_after) if r.measure_after > 0 else "-"
        recv_mode = r.recv_mode if r.recv_mode else "-"
        # Show timeout only when recv_mode is "recv_timeout", otherwise show "-"
        timeout_str = str(r.recv_timeout_ms) if r.recv_mode == "recv_timeout" and r.recv_timeout_ms > 0 else "-"
        # Use iteration_count (actual messages) instead of total_messages (configured)
        actual_count = r.iteration_count if r.iteration_count > 0 else r.total_messages
        table.add_row(
            str(i),
            format_msg_size(r.message_bytes),
            format_count(actual_count),
            r.transport,
            recv_mode,
            timeout_str,
            batch_str,
            measure_str,
            format_duration(duration_ms),
            format_gb_per_sec(r.gb_per_sec),
            format_throughput(r.msg_per_sec),
        )

    return table


def build_pure_actor_table(title: str, records: List[PureActorRecord], sort_key: str, n: int = 5) -> Table:
    """Build a rich Table for pure actor records."""
    table = Table(title=title, show_header=True, header_style="bold")
    table.add_column("#", style="dim")
    table.add_column("Size")
    table.add_column("Count")
    table.add_column("Batch", justify="right")
    table.add_column("Measure After", justify="right")
    table.add_column("Total Time")
    table.add_column("GB/s", justify="right")
    table.add_column("Msg/s", justify="right")

    key_fn = lambda x: x.msg_per_sec
    top = sorted(records, key=key_fn, reverse=True)[:n]

    for i, r in enumerate(top, 1):
        batch_str = str(r.batch_size) if r.batch_size > 0 else "-"
        table.add_row(
            str(i),
            format_msg_size(r.message_bytes) if r.message_bytes > 0 else "-",
            format_count(r.total_messages),
            batch_str,
            format_count(r.measure_after),
            format_duration(r.total_time * 1000),  # Convert seconds to ms
            format_gb_per_sec(r.gb_per_sec),
            format_throughput(r.msg_per_sec),
        )

    return table


def main():
    stats_dir = os.getenv("STATS_DIR", "stats")
    pub_file = os.path.join(stats_dir, "publisher_stats.csv")
    sub_file = os.path.join(stats_dir, "receiver_stats.csv")
    pure_actor_file = os.path.join(stats_dir, "pure_actor_stats.csv")

    pub_records = read_csv(pub_file)
    sub_records = read_csv(sub_file)
    pure_actor_records = read_pure_actor_csv(pure_actor_file)
    all_records = pub_records + sub_records

    console = Console()

    # Filter subscriber records by phase
    sub_ok = [r for r in all_records if r.role == "subscriber" and r.status == "ok"]
    baseline = [r for r in sub_ok if r.phase == "baseline"]
    actor = [r for r in sub_ok if r.phase == "actor"]
    pure_actor_ok = [r for r in pure_actor_records if r.status == "ok"]

    # 4 tables: baseline GB/s, baseline msg/s, actor GB/s, actor msg/s
    if baseline:
        console.print(build_table("Top 5 Baseline by GB/s", baseline, "gb_per_sec", 5))
        console.print(build_table("Top 5 Baseline by Msg/s", baseline, "msg_per_sec", 5))
    if actor:
        console.print(build_table("Top 5 Actor by GB/s", actor, "gb_per_sec", 5))
        console.print(build_table("Top 5 Actor by Msg/s", actor, "msg_per_sec", 5))
    if pure_actor_ok:
        console.print(build_pure_actor_table("Top 5 Pure Actor by Msg/s", pure_actor_ok, "msg_per_sec", 5))

    if not baseline and not actor and not pure_actor_ok:
        console.print("[yellow]No records found. Run benchmarks first.[/]")
        console.print(f"[dim]Expected: {pub_file}, {sub_file}, {pure_actor_file}[/]")


if __name__ == "__main__":
    main()
