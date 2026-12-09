package com.utkrisht.ratelimiter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.Test;

public class DecisionTest {

    @Test
    public void tokenBucketReportsRemainingAndRetryAfter() {
        FakeClock clock = new FakeClock();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3, 2, clock); // 2 tokens/sec

        Decision first = limiter.acquire();
        assertTrue(first.allowed());
        assertEquals(2, first.remaining());
        assertEquals(0, first.retryAfterNanos());

        limiter.acquire(2);
        Decision denied = limiter.acquire();
        assertFalse(denied.allowed());
        assertEquals(0, denied.remaining());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(500), denied.retryAfterNanos()); // 1 token at 2/s
        assertEquals(1, denied.retryAfterSeconds());
    }

    @Test
    public void impossibleRequestsReportNever() {
        Decision d = new TokenBucketRateLimiter(2, 1, new FakeClock()).acquire(5);
        assertFalse(d.allowed());
        assertEquals(Decision.NEVER, d.retryAfterNanos());
    }

    @Test
    public void logReportsRemainingAndRetryAfter() {
        FakeClock clock = new FakeClock();
        SlidingWindowLogRateLimiter limiter =
                new SlidingWindowLogRateLimiter(2, 1, TimeUnit.SECONDS, clock);
        assertEquals(1, limiter.acquire().remaining());
        clock.advance(300, TimeUnit.MILLISECONDS);
        assertEquals(0, limiter.acquire().remaining());
        clock.advance(100, TimeUnit.MILLISECONDS); // t = 400ms; oldest entry leaves at t = 1000ms
        Decision denied = limiter.acquire();
        assertFalse(denied.allowed());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(600), denied.retryAfterNanos());
    }

    // ---- the key property: the retry hint is sufficient and not wildly pessimistic ----

    @Test
    public void tokenBucketRetryHintIsSufficientAndTight() {
        checkRetryHint(clock -> new TokenBucketRateLimiter(10, 3.7, clock));
    }

    @Test
    public void logRetryHintIsSufficientAndTight() {
        checkRetryHint(clock -> new SlidingWindowLogRateLimiter(10, 1, TimeUnit.SECONDS, clock));
    }

    @Test
    public void counterRetryHintIsSufficientAndTight() {
        checkRetryHint(clock -> new SlidingWindowCounterRateLimiter(10, 1, TimeUnit.SECONDS, clock));
    }

    /** One step of recorded traffic: advance time, then ask for some permits. */
    private record Step(long advanceMillis, int permits) {}

    /**
     * Generates random traffic and replays the identical script on two limiters. On the first, a
     * denied request must succeed after waiting exactly the hint. On the second, waiting clearly
     * less than the hint (2ms less) must still be denied, so the hint is not needlessly large.
     */
    private static void checkRetryHint(Function<FakeClock, RateLimiter> factory) {
        Random random = new Random(42);
        int checked = 0;
        for (int trial = 0; trial < 500; trial++) {
            List<Step> script = new ArrayList<>();
            int steps = random.nextInt(40);
            for (int i = 0; i < steps; i++) {
                script.add(new Step(random.nextInt(400), 1 + random.nextInt(3)));
            }
            int permits = 1 + random.nextInt(4);
            long startNanos = random.nextInt(1_000_000);

            FakeClock clockA = new FakeClock(startNanos);
            RateLimiter limiterA = factory.apply(clockA);
            replay(script, clockA, limiterA);
            Decision denied = limiterA.acquire(permits);
            if (denied.allowed()) {
                continue; // this traffic did not exhaust the limiter, nothing to check
            }
            checked++;
            long hint = denied.retryAfterNanos();
            assertTrue("hint must be positive", hint > 0 && hint != Decision.NEVER);

            // Sufficient: waiting the hint makes the same request succeed.
            clockA.advance(hint, TimeUnit.NANOSECONDS);
            assertTrue("trial " + trial + ": waiting the hinted time must succeed",
                    limiterA.acquire(permits).allowed());

            // Tight: on an identical timeline, waiting 2ms less than the hint must still fail.
            long slack = TimeUnit.MILLISECONDS.toNanos(2);
            if (hint > slack) {
                FakeClock clockB = new FakeClock(startNanos);
                RateLimiter limiterB = factory.apply(clockB);
                replay(script, clockB, limiterB);
                assertFalse(limiterB.acquire(permits).allowed()); // same denial as before
                clockB.advance(hint - slack, TimeUnit.NANOSECONDS);
                assertFalse("trial " + trial + ": hint is needlessly pessimistic",
                        limiterB.acquire(permits).allowed());
            }
        }
        assertTrue("the random traffic should have produced plenty of denials, got " + checked, checked > 50);
    }

    private static void replay(List<Step> script, FakeClock clock, RateLimiter limiter) {
        for (Step step : script) {
            clock.advance(step.advanceMillis(), TimeUnit.MILLISECONDS);
            limiter.acquire(step.permits());
        }
    }
}
