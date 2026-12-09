package com.utkrisht.ratelimiter;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Exact sliding window limiter: at most {@code limit} permits in any window of the given length.
 *
 * <p>Keeps a timestamp per granted permit, so it is exact but uses O(limit) memory per limiter.
 * Use {@link SlidingWindowCounterRateLimiter} when memory matters more than exactness.
 */
public final class SlidingWindowLogRateLimiter implements RateLimiter {

    private final int limit;
    private final long windowNanos;
    private final LongSupplier nanoClock;
    private final ArrayDeque<Long> timestamps = new ArrayDeque<>();

    public SlidingWindowLogRateLimiter(int limit, long window, TimeUnit unit) {
        this(limit, window, unit, System::nanoTime);
    }

    public SlidingWindowLogRateLimiter(int limit, long window, TimeUnit unit, LongSupplier nanoClock) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        if (window <= 0) {
            throw new IllegalArgumentException("window must be positive");
        }
        this.limit = limit;
        this.windowNanos = unit.toNanos(window);
        this.nanoClock = nanoClock;
    }

    @Override
    public synchronized Decision acquire(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive");
        }
        if (permits > limit) {
            return Decision.denied(0L, Decision.NEVER);
        }
        long now = nanoClock.getAsLong();
        // Drop entries that have slid out of the window. Subtraction keeps this safe if
        // nanoTime has wrapped around.
        while (!timestamps.isEmpty() && now - timestamps.peekFirst() >= windowNanos) {
            timestamps.pollFirst();
        }
        int used = timestamps.size();
        if (used + permits > limit) {
            // We need this many of the oldest entries to expire before the request fits.
            int mustExpire = used + permits - limit;
            Iterator<Long> oldestFirst = timestamps.iterator();
            long boundary = 0L;
            for (int i = 0; i < mustExpire; i++) {
                boundary = oldestFirst.next();
            }
            return Decision.denied(limit - used, boundary + windowNanos - now);
        }
        for (int i = 0; i < permits; i++) {
            timestamps.addLast(now);
        }
        return Decision.allowed(limit - used - permits);
    }
}
