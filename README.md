# rate-limiter

Thread-safe, dependency-free rate limiters for Java 17+: token bucket, exact sliding window log,
approximate sliding window counter, a per-key wrapper with bounded memory, and a drop-in HTTP
handler that returns `429` with `Retry-After`. Time is injectable, so every behavior is tested
deterministically with no `Thread.sleep`.

## Quick start

```java
// Burst of 100, then 10 requests per second
RateLimiter limiter = new TokenBucketRateLimiter(100, 10);

Decision d = limiter.acquire();
if (d.allowed()) {
    handleRequest();                      // d.remaining() = budget left
} else {
    respond429(d.retryAfterSeconds());    // exact wait until a retry would succeed
}

// Just need yes/no
if (limiter.tryAcquire()) { ... }

// At most 5 requests in any 1-second window (exact)
RateLimiter strict = new SlidingWindowLogRateLimiter(5, 1, TimeUnit.SECONDS);

// Independent limit per user, with bounded memory
KeyedRateLimiter<String> perUser = new KeyedRateLimiter<>(
        () -> new TokenBucketRateLimiter(20, 5),
        Duration.ofMinutes(10),   // drop keys idle this long
        100_000);                 // hard cap on tracked keys
perUser.acquire("alice");
```

### HTTP

```java
HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
server.createContext("/", new RateLimitedHttpHandler(
        myHandler, perClientLimiter, RateLimitedHttpHandler.clientAddress()));
```

Allowed requests get `X-RateLimit-Remaining`. Rejected ones get `429` and `Retry-After` and never
reach your handler. Try it:

```bash
java -cp target/classes com.utkrisht.ratelimiter.http.HttpDemoServer 8080
for i in $(seq 1 8); do curl -s -o /dev/null -w "%{http_code}\n" localhost:8080/; done
# 200 x5, then 429 x3
```

## Build, test, run

```bash
mvn test
mvn package
java -cp target/classes com.utkrisht.ratelimiter.Demo
java -cp target/classes com.utkrisht.ratelimiter.Benchmark 8 5   # 8 threads, 5 seconds each
```

## Choosing an algorithm

| Algorithm | Memory | Accuracy | Allows bursts | Best for |
| --- | --- | --- | --- | --- |
| Token bucket | O(1) | Exact for its model | Yes, up to capacity | API rate limits where short bursts are fine |
| Sliding window log | O(limit) | Exact | Only within the limit | Strict limits with a small limit (logins, SMS) |
| Sliding window counter | O(1) | Approximate | Slightly | High-volume limits where memory matters |

## Design decisions

**Lazy refill, no background thread.** The token bucket computes tokens from elapsed time on each
call. There is nothing to schedule or shut down, and an idle limiter costs nothing.

**Lock-free token bucket.** State is an immutable `(tokens, lastRefill)` snapshot in an
`AtomicReference`, updated with compare-and-set. If two threads race, the loser recomputes from
the fresh snapshot, so the bucket can never over-grant. The trade-off is one small allocation per
successful call. The two sliding window limiters use `synchronized` because their state is
multi-field and the critical section is tiny.

**Injectable clock.** All limiters take a `LongSupplier` nanosecond clock. Tests advance a fake
clock instead of sleeping, so they are fast and deterministic. Time comparisons use subtraction,
which stays correct if `System.nanoTime()` wraps (a test covers this).

**All-or-nothing multi-permit requests.** `acquire(n)` either grants all `n` permits or none, and
a rejected request does not consume anything.

**Retry hints computed from state, not guessed.** A denied `Decision` carries the time until the
same request would succeed if no other traffic arrived. The token bucket solves for the missing
tokens, the log finds when enough old entries expire, and the counter solves its sliding estimate
for the elapsed fraction (in this window, or the next one). A randomized test checks that waiting
the hint always works and that waiting 2 ms less never does.

**The sliding window counter is an approximation.** It estimates the current window as
`previous * (1 - elapsedFraction) + current`. This removes the boundary burst of a plain fixed
window (up to 2x the limit across a window edge) using O(1) memory, but assumes the previous
window's traffic was evenly spread.

**Bounded memory for per-key limiting.** Idle keys expire after a TTL, and a hard cap evicts the
least recently used keys. Eviction runs inside normal calls (every 1024 calls, or when the cap is
exceeded), so there is no background thread. The TTL should be at least the time to fully refill,
so dropping a key never forgives an active limit. The cap evicts down to 90% to avoid sorting on
every insert at capacity, and a capped-out eviction can reset a throttled key, so it is a safety
valve rather than the primary policy.

## Testing

41 tests cover burst and refill, capacity capping, multi-permit atomicity, window rollover,
boundary-burst prevention, `nanoTime` wraparound, input validation, retry-hint correctness on
random traffic, key eviction (idle, active, LRU cap, concurrent load), an HTTP integration test
against a real local server, and concurrency: 16 threads race on one limiter with a frozen clock,
and the number of granted requests must equal the limit exactly.

## Limitations and next steps

- Single JVM only. A distributed limiter (shared across servers) needs shared state, for example
  Redis with an atomic Lua script. This is the natural next extension.
- The HTTP handler keys on the socket address by default. Behind a proxy, supply a key extractor
  and only trust `X-Forwarded-For` if the proxy overwrites it.
- The `Benchmark` class is a rough harness. For publishable numbers, port it to JMH.
