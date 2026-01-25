# Performance Analysis

## Current Performance Issues

### Stats from Latest Run:
- **Actor phase**: 16,778 msg/s (very slow!)
- **Baseline phase**: 753,911 msg/s (45x faster)

### Identified Bottlenecks:

1. **Small batch sizes causing excessive actor calls**:
   - Subscriber: 50 messages/batch → 2,000 actor calls for 100k messages
   - Publisher: 1,000 messages/batch → 2,000 actor calls for 2M messages
   - Each actor call has overhead (proxy creation, message queuing, dispatch)

2. **`await asyncio.sleep(0)` on every batch**:
   - Yields to event loop, adding overhead
   - Called 2,000 times for subscriber

3. **`self_as()` called on every batch**:
   - Creates new ActorProxy each time
   - Called 2,000 times for subscriber

4. **Actor mailbox overhead**:
   - Each message goes through mailbox.send() → create_task(dispatch())
   - Recursive dispatch pattern adds call stack overhead

## Profiling Setup

### Usage:
```bash
# Run with profiling enabled
./scripts/run.sh --profile

# Analyze profiles
./scripts/analyze_profiles.sh

# Or view interactively
snakeviz profiles/subscriber.prof
snakeviz profiles/publisher.prof
```

### Dependencies:
```bash
uv pip install --extra profiling
```

## Optimizations Applied:

1. **Increased batch sizes**:
   - Subscriber: 50 → 500 (reduces actor calls from 2,000 to 200 for 100k messages)
   - Publisher: 1,000 → 5,000 (reduces actor calls from 2,000 to 400 for 2M messages)

2. **Cached `self_as()` result**:
   - Store `self._self_ref = self.self_as()` as instance variable
   - Reuse instead of creating new proxy on every batch
   - Reduces proxy creation overhead by 100%

3. **Reduced `asyncio.sleep(0)` calls**:
   - Only yield every 10 batches instead of every batch
   - Reduces yield overhead by 90% while still preventing recursion

## Expected Performance Improvement:

- **Actor calls reduced**: 2,000 → 200 for subscriber (10x reduction)
- **Proxy creation reduced**: 2,000 → 1 for subscriber (2000x reduction)
- **Yield overhead reduced**: 2,000 → 20 for subscriber (100x reduction)

**Expected actor throughput**: Should improve from ~17k msg/s to 100k+ msg/s (6x improvement)

## Additional Recommendations:

1. **Profile with `--profile` flag** to identify remaining bottlenecks
2. **Monitor actor mailbox queue size** - if it grows, increase batch sizes further
3. **Consider even larger batches** (1000-2000 for subscriber) if profiling shows mailbox overhead is still high
