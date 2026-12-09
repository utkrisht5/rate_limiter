package com.utkrisht.ratelimiter;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Approximate sliding window limiter using two fixed-window counters.
 *
 * <p>The estimate for the current sliding window is
 * {@code previousCount * (1 - fractionOfCurrentWindowElapsed) + currentCount}. It uses O(1)
 * memory and avoids the burst-at-the-boundary problem of a plain fixed window, at the cost of
 * assuming requests in the previous window were evenly spread.
 */
public final class SlidingWindowCounterRateLimiter implements RateLimiter {

    private final int limit;
    private final long windowNanos;
    private final LongSupplier nanoClock;

    private long currentWindowIndex;
    private long currentCount;
    private long previousCount;

    public SlidingWindowCounterRateLimiter(int limit, long window, TimeUnit unit) {
        this(limit, window, unit, System::nanoTime);
    }

    public SlidingWindowCounterRateLimiter(int limit, long window, TimeUnit unit, LongSupplier nanoClock) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        if (window <= 0) {
            throw new IllegalArgumentException("window must be positive");
        }
        this.limit = limit;
        this.windowNanos = unit.toNanos(window);
        this.nanoClock = nanoClock;
        this.currentWindowIndex = Math.floorDiv(nanoClock.getAsLong(), windowNanos);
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
        rollWindows(Math.floorDiv(now, windowNanos));

        double elapsedFraction = (double) Math.floorMod(now, windowNanos) / windowNanos;
        double estimate = previousCount * (1.0 - elapsedFraction) + currentCount;
        if (estimate + permits > limit) {
            return Decision.denied(
                    (long) Math.floor(Math.max(0.0, limit - estimate)),
                    retryAfterNanos(permits, elapsedFraction));
        }
        currentCount += permits;
        return Decision.allowed((long) Math.floor(Math.max(0.0, limit - estimate - permits)));
    }

    /**
     * How long until the estimate drops enough for this request, assuming no other traffic.
     * Solves the sliding estimate for the elapsed fraction, first inside the current window and,
     * if that cannot work, in the next one.
     */
    private long retryAfterNanos(int permits, double elapsedFraction) {
        double room = limit - currentCount - permits;
        if (previousCount > 0 && room >= 0) {
            double neededFraction = 1.0 - room / previousCount;
            if (neededFraction > elapsedFraction) {
                return (long) Math.ceil((neededFraction - elapsedFraction) * windowNanos) + 1;
            }
        }
        // Wait for the window to roll over: then today's count becomes the "previous" count.
        double untilRoll = (1.0 - elapsedFraction) * windowNanos;
        double neededFraction = currentCount > 0
                ? Math.max(0.0, 1.0 - (double) (limit - permits) / currentCount)
                : 0.0;
        return (long) Math.ceil(untilRoll + neededFraction * windowNanos) + 1;
    }

    private void rollWindows(long index) {
        if (index == currentWindowIndex) {
            return;
        }
        if (index == currentWindowIndex + 1) {
            previousCount = currentCount;
        } else if (index > currentWindowIndex + 1) {
            previousCount = 0; // a whole empty window passed
        } else {
            return; // clock went backwards: keep counting in the current window
        }
        currentCount = 0;
        currentWindowIndex = index;
    }
}
