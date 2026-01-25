# ZMQ Publisher-Subscriber Benchmark

Benchmark ZMQ throughput using [domo-actors](https://pypi.org/project/domo-actors/).

## Quick Start

```bash
./scripts/setup.sh        # Install dependencies
./scripts/run.sh          # Run single benchmark + stats CSV
./scripts/benchmark.sh    # Run full suite + stats CSVs
./scripts/read_stats.py   # Parse and report top results
./scripts/test.sh         # Run tests & checks
```

See [scripts/benchmark.sh](./scripts/benchmark.sh) for the full benchmark suite and [scripts/test.sh](./scripts/test.sh) for all checks.

## Configuration

Environment variables:
- `PUBSUB_MESSAGE_BYTES=1024` - Message size
- `PUBSUB_MESSAGE_COUNT=1000000` - Messages to send
- `PUBSUB_TRANSPORT=tcp` - tcp or ipc
- `PUBSUB_MEASURE_AFTER_COUNT=1000` - Log interval
- `PUBSUB_TIMEOUT_SECONDS=30` - Receive timeout

## Architecture

- [src/publisher/main.py](./src/publisher/main.py) - Publishes via PUB/PULL; runs actor + baseline phases
- [src/subscriber/main.py](./src/subscriber/main.py) - Receives via SUB/PUSH; runs actor + baseline phases
- [src/logger/main.py](./src/logger/main.py) - Stats logger; receives JSON metrics, writes CSV atomically

Each phase measures: `msg_per_sec`, `gb_per_sec`, start/end timestamps (ISO UTC), status.

## Message Flow

### Startup Sequence

```mermaid
sequenceDiagram
    participant Logger
    participant Publisher
    participant Subscriber
    
    Logger->>Logger: Bind PULL socket (port 5560)
    Publisher->>Publisher: Bind PUB socket (port 5555)
    Publisher->>Publisher: Bind PULL trigger socket (port 5556)
    Publisher->>Publisher: Wait for START trigger
    Subscriber->>Publisher: Connect SUB socket
    Subscriber->>Publisher: Connect PUSH trigger socket
    Subscriber->>Publisher: Send "START" trigger
    Publisher->>Publisher: Wait 200ms (slow-joiner protection)
    Publisher->>Subscriber: Start sending ZMQ PUB messages
    Subscriber->>Subscriber: Start receiving messages
```

### Actor Phase

```mermaid
flowchart LR
    P[Publisher Actor] -->|ZMQ PUB<br/>data messages| S[Subscriber Actor]
    S -->|Receive & count| S
    S -->|warmup_complete JSON<br/>via trigger socket<br/>warmup_rate| P
    P -->|Stats JSON<br/>phase: actor| L[Logger]
    S -->|Stats JSON<br/>phase: actor| L
    P -->|Actor phase complete| P2[Publisher Baseline]
    S -->|Actor phase complete| S2[Subscriber Baseline]
    
    style P fill:#e1f5ff
    style S fill:#e1f5ff
    style L fill:#fff4e1
    style P2 fill:#ffe1f5
    style S2 fill:#ffe1f5
```

### Baseline Phase

```mermaid
flowchart LR
    P[Publisher] -->|baseline_count JSON<br/>via PUB socket<br/>control message| S[Subscriber]
    S -->|Flush remaining<br/>actor messages| S
    S -->|BASELINE_READY<br/>via trigger socket| P
    P -->|ZMQ PUB<br/>baseline messages| S
    S -->|Receive & count| S
    S -->|BASELINE_COMPLETE<br/>via trigger socket| P
    P -->|Stats JSON<br/>phase: baseline| L[Logger]
    S -->|Stats JSON<br/>phase: baseline| L
    P -->|Cleanup ZMQ| P2[Exit]
    S -->|Cleanup ZMQ| S2[Exit]
    
    style P fill:#ffe1f5
    style S fill:#ffe1f5
    style L fill:#fff4e1
    style P2 fill:#e1ffe1
    style S2 fill:#e1ffe1
```

### Shutdown Sequence

```mermaid
sequenceDiagram
    participant run.sh
    participant Publisher
    participant Subscriber
    participant Logger
    
    Publisher->>Publisher: Cleanup ZMQ context
    Subscriber->>Subscriber: Cleanup ZMQ context
    run.sh->>Logger: Send shutdown JSON<br/>{"role": "control", "command": "shutdown"}
    Logger->>Logger: Process pending messages
    Logger->>Logger: Exit
    run.sh->>run.sh: Cleanup ports/IPC files
```

## Benchmark Pseudocode

Three versions measure actor overhead vs. baseline ZMQ:

**1. Pure Actor**: Sends messages to itself through the actor mailbox with no I/O. Processes `batch_size` messages per mailbox call (batching) to reduce dispatches. Measures theoretical maximum actor mailbox throughput.

**2. Baseline**: Direct socket operations in a tight loop with no actor system involved. Measures raw ZMQ performance without actor overhead.

**3. Actor+ZMQ**: Uses the actor system to send and receive ZMQ messages. Processes `batch_size` messages per mailbox call (batching). Supports different receive strategies: polling, blocking, or timeout-based.

**How measurements map to read_stats output**:

For each benchmark run, the following values are recorded and displayed:

1. **Size** (`message_bytes`): Message size in bytes (from `PUBSUB_MESSAGE_BYTES` env var, e.g., 100, 1024, 10000)

2. **Count** (`iteration_count`): Actual number of messages processed
   - Pure Actor: `messages_sent` (self-messages sent)
   - Actor+ZMQ actor phase: `messages_received` (messages received via actor mailbox)
   - Baseline: `baseline_count` (messages sent/received in tight loop)
   - After calibration: Uses calibrated count, not configured count

3. **Total Time**: `end_iso - start_iso` (ISO timestamps converted to milliseconds)
   - `start_iso`: Recorded at phase start using `isoformat_nanos_now()`
   - `end_iso`: Recorded at phase completion
   - Displayed as: `(end_iso - start_iso) × 1000` milliseconds

4. **Msg/s** (`msg_per_sec`): Calculated as `iteration_count / elapsed_seconds`
   - `elapsed_seconds = end_time - start_time` (using `time.perf_counter()`)
   - Example: 100,000 messages in 0.612 seconds = 163,319 msg/s

5. **GB/s** (`gb_per_sec`): Calculated as `(msg_per_sec × message_bytes) / (1024³)`
   - `1024³ = 1,073,741,824` bytes per GB
   - Example: 163,319 msg/s × 100 bytes / 1,073,741,824 = 0.0152 GB/s

6. **Protocol** (`transport`): Transport type (from `PUBSUB_TRANSPORT`, e.g., "tcp", "ipc")

7. **RecvMode** (`recv_mode`): Receive strategy (only for Actor+ZMQ subscriber, e.g., "poll", "recv_blocking", "recv_timeout")

8. **Timeout** (`recv_timeout_ms`): Timeout in milliseconds (only when `recv_mode="recv_timeout"`)

9. **Batch** (`batch_size`): Messages processed per mailbox call (from `PUBSUB_BATCH_SIZE`, e.g., 10, 1000)

**Calibration** (when warmup enabled):
- Actor phase measures: `rate = messages_received / elapsed_seconds`
- Baseline phase uses: `baseline_count = int(rate × target_seconds × 1.5)` to target ~15 seconds
- Example: If actor phase = 163,319 msg/s, baseline = int(163,319 × 10 × 1.5) = 2,449,785 messages

**CSV fields**:
- `total_messages`: Same as `iteration_count` (actual processed, not configured)
- `iteration_count`: Actual messages processed (used for calculations)
- `total_iterations`: Configured/expected count (for reference only)

Actor overhead = (Actor+ZMQ throughput) / (Baseline throughput). Pure actor measures theoretical maximum actor mailbox throughput.

## Lifecycle Protocols

### Starting Protocol

1. **Logger** starts first, binds to `LOGGER_ENDPOINT` (default: `tcp://127.0.0.1:5560`), waits for stats messages.
2. **Publisher** starts, binds PUB socket (port 5555 or IPC), binds PULL trigger socket (port 5556 or IPC), waits for subscriber trigger.
3. **Subscriber** connects SUB socket to publisher, connects PUSH trigger socket, sends `START` trigger to publisher.
4. **Publisher** receives trigger, waits 200ms for slow-joiner protection, starts publishing.
5. **Subscriber** starts receiving after sending trigger.

Startup order enforced by `run.sh`: logger → publisher (with socket readiness check) → subscriber.

### Stopping Protocol

**Normal completion:**
1. Publisher completes actor phase, sends baseline count to subscriber, runs baseline phase, waits for `BASELINE_COMPLETE` ACK.
2. Subscriber completes actor phase, sends warmup ACK, receives baseline count, runs baseline phase, sends `BASELINE_COMPLETE` ACK.
3. Both actors call `cleanup()`: close logger socket, destroy ZMQ context, signal completion via shared event.
4. Main loop waits for completion events (with timeout), closes actor stage.
5. Logger receives graceful shutdown command (`{"role": "control", "command": "shutdown"}`), exits after processing pending messages.

**Error/timeout:**
- Subscriber timeout: sends timeout stats, calls `cleanup(error=True)`, exits with code 1.
- Publisher timeout: logs error, calls `cleanup()`, exits with code 1.
- Both set shared exit code and signal completion event before exiting.

### Cancellation Protocol

**Signal handling (SIGINT/SIGTERM):**
1. [run.sh](./scripts/run.sh) and [benchmark.sh](./scripts/benchmark.sh) trap INT/TERM, set `INTERRUPTED=1` flag.
2. Cleanup function kills all processes: publisher (SIGTERM, then SIGKILL if needed), subscriber (SIGTERM, then SIGKILL), logger (graceful shutdown request, then SIGTERM/SIGKILL).
3. Python processes catch `KeyboardInterrupt`, log message, exit with code 0.
4. Logger handles SIGINT/SIGTERM via signal handlers, sets running flag to False, exits loop.
5. All processes call `cleanup.sh` to kill remaining ZMQ processes and clean ports/IPC files.

**Exit codes:**
- `0`: Normal completion or graceful cancellation
- `1`: Error or timeout
- `130`: SIGINT (Ctrl-C) - treated as interrupt in benchmark suite

**Cleanup order:**
1. Kill publisher/subscriber processes (with timeout checks)
2. Send logger shutdown command
3. Wait for graceful shutdown (up to 2s)
4. Force kill if still running
5. Run `cleanup.sh` to clean ports/IPC files
6. Remove IPC socket files (`/tmp/pubsub.ipc`, `/tmp/trigger.ipc`)

## Results

Stats written to `publisher_stats.csv` and `receiver_stats.csv` after each run. Parse with `./scripts/read_stats.py` to get top N results by throughput.

## Testing

Run all checks with [scripts/test.sh](./scripts/test.sh): formatting, linting, type checking, complexity analysis, and tests.

See [pyproject.toml](./pyproject.toml) for tool config.
