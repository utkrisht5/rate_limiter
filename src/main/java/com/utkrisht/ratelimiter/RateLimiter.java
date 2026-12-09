package com.utkrisht.ratelimiter;

/**
 * A non-blocking rate limiter. Callers ask for permission and get an immediate answer.
 * Implementations are thread-safe.
 */
public interface RateLimiter {

    /**
     * Tries to take {@code permits} permits atomically: either all are granted or none are. The
     * result says whether it worked, how much budget remains, and when to retry if it did not.
     *
     * @throws IllegalArgumentException if permits is not positive
     */
    Decision acquire(int permits);

    default Decision acquire() {
        return acquire(1);
    }

    /** Convenience wrapper around {@link #acquire(int)} when only the yes/no answer matters. */
    default boolean tryAcquire(int permits) {
        return acquire(permits).allowed();
    }

    default boolean tryAcquire() {
        return tryAcquire(1);
    }
}
