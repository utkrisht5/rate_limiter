package com.utkrisht.ratelimiter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Per-key rate limiting (per user, per IP, per API key). Each key gets its own independent
 * limiter, created on first use from the supplied factory.
 *
 * <p>Memory is bounded by two optional policies:
 * <ul>
 *   <li><b>Idle TTL:</b> a key not seen for this long is dropped. Pick a TTL at least as long as
 *       it takes a limiter to fully refill; then dropping a key loses nothing, because a fresh
 *       limiter starts full anyway.</li>
 *   <li><b>Max keys:</b> a hard cap. When exceeded, the least recently used keys are evicted down
 *       to 90% of the cap, so the cost of eviction is spread over many insertions. Evicting a key
 *       that was still throttled resets its budget, so treat this as a safety valve, not as the
 *       primary policy.</li>
 * </ul>
 * Eviction runs opportunistically inside calls (every {@value #SWEEP_INTERVAL} calls, or when the
 * cap is exceeded), so there is no background thread. {@link #evictIdle()} can also be called
 * from a scheduler.
 */
public final class KeyedRateLimiter<K> {

    static final int SWEEP_INTERVAL = 1024;

    private static final class Entry {
        final RateLimiter limiter;
        volatile long lastAccessNanos;

        Entry(RateLimiter limiter, long now) {
            this.limiter = limiter;
            this.lastAccessNanos = now;
        }
    }

    private final ConcurrentHashMap<K, Entry> entries = new ConcurrentHashMap<>();
    private final Supplier<RateLimiter> factory;
    private final long idleTtlNanos; // 0 = disabled
    private final int maxKeys;       // Integer.MAX_VALUE = disabled
    private final LongSupplier nanoClock;
    private final AtomicLong calls = new AtomicLong();

    /** No eviction. Fine for small, fixed key sets. */
    public KeyedRateLimiter(Supplier<RateLimiter> factory) {
        this(factory, null, Integer.MAX_VALUE, System::nanoTime);
    }

    public KeyedRateLimiter(Supplier<RateLimiter> factory, Duration idleTtl, int maxKeys) {
        this(factory, idleTtl, maxKeys, System::nanoTime);
    }

    public KeyedRateLimiter(Supplier<RateLimiter> factory, Duration idleTtl, int maxKeys, LongSupplier nanoClock) {
        this.factory = Objects.requireNonNull(factory, "factory");
        if (idleTtl != null && (idleTtl.isZero() || idleTtl.isNegative())) {
            throw new IllegalArgumentException("idleTtl must be positive");
        }
        if (maxKeys <= 0) {
            throw new IllegalArgumentException("maxKeys must be positive");
        }
        this.idleTtlNanos = idleTtl == null ? 0L : idleTtl.toNanos();
        this.maxKeys = maxKeys;
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    }

    public Decision acquire(K key, int permits) {
        Objects.requireNonNull(key, "key");
        long now = nanoClock.getAsLong();
        Entry entry = entries.computeIfAbsent(key, k -> new Entry(factory.get(), now));
        entry.lastAccessNanos = now;
        Decision decision = entry.limiter.acquire(permits);
        maybeEvict(now);
        return decision;
    }

    public Decision acquire(K key) {
        return acquire(key, 1);
    }

    public boolean tryAcquire(K key) {
        return acquire(key, 1).allowed();
    }

    public boolean tryAcquire(K key, int permits) {
        return acquire(key, permits).allowed();
    }

    /** Number of keys currently tracked. */
    public int trackedKeys() {
        return entries.size();
    }

    /** Drops every key idle for at least the TTL. Returns how many were removed. */
    public int evictIdle() {
        if (idleTtlNanos == 0L) {
            return 0;
        }
        long now = nanoClock.getAsLong();
        int removed = 0;
        for (Map.Entry<K, Entry> e : entries.entrySet()) {
            if (now - e.getValue().lastAccessNanos >= idleTtlNanos && entries.remove(e.getKey(), e.getValue())) {
                removed++;
            }
        }
        return removed;
    }

    private void maybeEvict(long now) {
        boolean periodic = (calls.incrementAndGet() & (SWEEP_INTERVAL - 1)) == 0;
        boolean overCap = entries.size() > maxKeys;
        if (!periodic && !overCap) {
            return;
        }
        evictIdle();
        if (entries.size() > maxKeys) {
            evictLeastRecentlyUsed((int) (maxKeys * 0.9));
        }
    }

    /** A key, its entry, and the access time captured once so sorting sees stable values. */
    private record Candidate<K>(K key, Entry entry, long lastAccessNanos) {}

    private void evictLeastRecentlyUsed(int targetSize) {
        // Other threads keep updating lastAccessNanos, and sorting by a changing value can break
        // the sort's contract, so capture each timestamp once. A slightly stale order only affects
        // which of the oldest keys go first.
        List<Candidate<K>> snapshot = new ArrayList<>(entries.size());
        for (Map.Entry<K, Entry> e : entries.entrySet()) {
            snapshot.add(new Candidate<>(e.getKey(), e.getValue(), e.getValue().lastAccessNanos));
        }
        long reference = nanoClock.getAsLong();
        // Age = reference - lastAccess stays correct if nanoTime wraps; oldest = largest age.
        snapshot.sort(Comparator.comparingLong((Candidate<K> c) -> reference - c.lastAccessNanos()).reversed());
        int toRemove = snapshot.size() - targetSize;
        for (int i = 0; i < toRemove && i < snapshot.size(); i++) {
            Candidate<K> c = snapshot.get(i);
            entries.remove(c.key(), c.entry());
        }
    }
}
