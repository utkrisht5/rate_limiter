package com.utkrisht.ratelimiter;

/**
 * The outcome of a rate limit check.
 *
 * @param allowed          whether the request may proceed
 * @param remaining        permits still available after this call (never negative)
 * @param retryAfterNanos  when denied, how long to wait before the same request could succeed,
 *                         assuming no other traffic; {@link #NEVER} if it can never succeed;
 *                         0 when allowed
 */
public record Decision(boolean allowed, long remaining, long retryAfterNanos) {

    /** Returned as the retry hint for requests that can never succeed (for example permits > capacity). */
    public static final long NEVER = Long.MAX_VALUE;

    public static Decision allowed(long remaining) {
        return new Decision(true, Math.max(0L, remaining), 0L);
    }

    public static Decision denied(long remaining, long retryAfterNanos) {
        return new Decision(false, Math.max(0L, remaining), retryAfterNanos);
    }

    /** Retry hint rounded up to whole seconds, ready for an HTTP {@code Retry-After} header. */
    public long retryAfterSeconds() {
        if (retryAfterNanos == NEVER) {
            return Long.MAX_VALUE;
        }
        return (retryAfterNanos + 999_999_999L) / 1_000_000_000L;
    }
}
