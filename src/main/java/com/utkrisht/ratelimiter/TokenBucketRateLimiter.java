package com.utkrisht.ratelimiter;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Token bucket limiter: allows bursts up to {@code capacity}, then a sustained rate of
 * {@code refillPerSecond}.
 *
 * <p>Tokens are refilled lazily on each call from the elapsed time, so there is no background
 * thread. State is an immutable snapshot swapped with compare-and-set, so the hot path takes no
 * lock. Under heavy contention a thread may retry its CAS, but some thread always makes progress.
 */
public final class TokenBucketRateLimiter implements RateLimiter {

    private static final class State {
        final double tokens;
        final long lastRefillNanos;

        State(double tokens, long lastRefillNanos) {
            this.tokens = tokens;
            this.lastRefillNanos = lastRefillNanos;
        }
    }

    private final long capacity;
    private final double refillPerNano;
    private final LongSupplier nanoClock;
    private final AtomicReference<State> state;

    public TokenBucketRateLimiter(long capacity, double refillPerSecond) {
        this(capacity, refillPerSecond, System::nanoTime);
    }

    /** The clock is injectable so tests can control time instead of sleeping. */
    public TokenBucketRateLimiter(long capacity, double refillPerSecond, LongSupplier nanoClock) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        if (!(refillPerSecond > 0)) {
            throw new IllegalArgumentException("refillPerSecond must be positive");
        }
        this.capacity = capacity;
        this.refillPerNano = refillPerSecond / 1_000_000_000.0;
        this.nanoClock = nanoClock;
        this.state = new AtomicReference<>(new State(capacity, nanoClock.getAsLong()));
    }

    @Override
    public Decision acquire(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive");
        }
        if (permits > capacity) {
            return Decision.denied(0L, Decision.NEVER); // can never succeed, so do not even try
        }
        while (true) {
            State current = state.get();
            long now = nanoClock.getAsLong();
            double available = refilled(current, now);
            if (available < permits) {
                double deficit = permits - available;
                long waitNanos = (long) Math.ceil(deficit / refillPerNano);
                return Decision.denied((long) Math.floor(available), waitNanos);
            }
            State next = new State(available - permits, now);
            if (state.compareAndSet(current, next)) {
                return Decision.allowed((long) Math.floor(available - permits));
            }
            // Another thread changed the state first: recompute from the fresh snapshot.
        }
    }

    /** Approximate tokens available right now, without consuming any. */
    public double availablePermits() {
        return refilled(state.get(), nanoClock.getAsLong());
    }

    private double refilled(State s, long now) {
        long elapsed = Math.max(0L, now - s.lastRefillNanos);
        return Math.min((double) capacity, s.tokens + elapsed * refillPerNano);
    }
}
