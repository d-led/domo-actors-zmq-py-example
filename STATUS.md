# Project Status

Stats logger integrated; both publisher and subscriber send JSON metrics to `src/logger/main.py` which writes atomically to `stats/publisher_stats.csv` and `stats/receiver_stats.csv`.

## Directory Structure

- `logs/` - Benchmark output logs and detailed results (gitignored)
- `stats/` - CSV stats files from benchmarks (gitignored)

## CSV Format

Both CSVs use headers: `role, pid, phase, start_iso, end_iso, message_bytes, total_messages, transport, measure_after, iteration_count, total_iterations, msg_per_sec, gb_per_sec, status, comment`

- `role`: "publisher" or "subscriber"
- `phase`: "actor" or "baseline"
- Timestamps in ISO format (UTC)
- `status`: "ok" or "error"

Run `./scripts/read_stats.py` to extract top results by GB/s and msg/s.

## Quick Start

```bash
./scripts/setup.sh        # Install dependencies
./scripts/run.sh          # Single benchmark + stats to stats/
./scripts/benchmark.sh    # Full suite + stats & logs to stats/, logs/
./scripts/read_stats.py   # Parse stats/ and report top results
./scripts/test.sh         # Tests & checks
```
