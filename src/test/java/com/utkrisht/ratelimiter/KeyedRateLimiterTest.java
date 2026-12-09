package com.utkrisht.ratelimiter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class KeyedRateLimiterTest {

    @Test
    public void eachKeyHasItsOwnBudget() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<String> limiter =
                new KeyedRateLimiter<>(() -> new TokenBucketRateLimiter(2, 1, clock));

        assertTrue(limiter.tryAcquire("alice"));
        assertTrue(limiter.tryAcquire("alice"));
        assertFalse(limiter.tryAcquire("alice"));

        assertTrue(limiter.tryAcquire("bob")); // alice being throttled does not affect bob
        assertEquals(2, limiter.trackedKeys());
    }

    @Test
    public void acquireReturnsTheDecisionForThatKey() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<String> limiter =
                new KeyedRateLimiter<>(() -> new TokenBucketRateLimiter(1, 1, clock));
        assertTrue(limiter.acquire("alice").allowed());
        Decision denied = limiter.acquire("alice");
        assertFalse(denied.allowed());
        assertEquals(1, denied.retryAfterSeconds());
    }

    @Test(expected = NullPointerException.class)
    public void rejectsNullKey() {
        new KeyedRateLimiter<String>(() -> new TokenBucketRateLimiter(1, 1)).tryAcquire(null);
    }

    @Test
    public void evictsKeysIdleForAtLeastTheTtl() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<String> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(5, 1, clock), Duration.ofMinutes(10), 1000, clock);

        limiter.tryAcquire("old");
        clock.advance(6, TimeUnit.MINUTES);
        limiter.tryAcquire("recent");
        clock.advance(5, TimeUnit.MINUTES); // old idle 11 min, recent idle 5 min

        assertEquals(1, limiter.evictIdle());
        assertEquals(1, limiter.trackedKeys());
    }

    @Test
    public void activeKeysAreNotEvictedAndKeepTheirState() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<String> limiter = new KeyedRateLimiter<>(
                // One token per ~28 hours, so nothing refills during the 20 simulated minutes below.
                () -> new TokenBucketRateLimiter(1, 0.00001, clock), Duration.ofMinutes(10), 1000, clock);

        assertTrue(limiter.tryAcquire("busy"));
        for (int i = 0; i < 5; i++) {
            clock.advance(4, TimeUnit.MINUTES); // always touched within the TTL
            assertFalse(limiter.tryAcquire("busy"));
            assertEquals(0, limiter.evictIdle());
        }
        assertEquals(1, limiter.trackedKeys());
    }

    @Test
    public void periodicSweepEvictsWithoutAnExplicitCall() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<Integer> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(5, 1, clock), Duration.ofSeconds(30), 1_000_000, clock);

        for (int i = 0; i < 100; i++) {
            limiter.tryAcquire(i);
        }
        clock.advance(1, TimeUnit.MINUTES);
        // Enough further calls on one key to trigger the periodic sweep.
        for (int i = 0; i < KeyedRateLimiter.SWEEP_INTERVAL; i++) {
            limiter.tryAcquire(-1);
        }
        assertEquals("the 100 idle keys should be gone, only the active key remains", 1, limiter.trackedKeys());
    }

    @Test
    public void maxKeysCapEvictsLeastRecentlyUsed() {
        FakeClock clock = new FakeClock();
        KeyedRateLimiter<Integer> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(5, 1, clock), null, 100, clock);

        for (int i = 0; i < 100; i++) {
            clock.advance(1, TimeUnit.SECONDS);
            limiter.tryAcquire(i); // key 0 is the oldest, key 99 the newest
        }
        assertEquals(100, limiter.trackedKeys());

        // No clock advance here, so key 99 gets no refill before the checks below.
        limiter.tryAcquire(100); // 101st key crosses the cap and triggers eviction to 90

        assertTrue("size should be back at or below the 90% target", limiter.trackedKeys() <= 90);
        // The newest keys survive, so they still remember their consumed token: bucket of 5 with
        // 1 used leaves 4, so exactly 4 more calls succeed and the 5th fails (clock is frozen).
        int granted = 0;
        for (int i = 0; i < 5; i++) {
            if (limiter.tryAcquire(99)) {
                granted++;
            }
        }
        assertEquals(4, granted);
    }

    @Test
    public void trackedKeysStayBoundedUnderConcurrentLoad() throws Exception {
        final int maxKeys = 500;
        KeyedRateLimiter<Integer> limiter = new KeyedRateLimiter<>(
                () -> new TokenBucketRateLimiter(5, 1), null, maxKeys);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        for (int t = 0; t < 8; t++) {
            final int offset = t * 100_000;
            pool.submit(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < 20_000; i++) {
                    limiter.tryAcquire(offset + i); // all distinct keys
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS));

        // Allow slack: threads can briefly overshoot before the next eviction runs.
        assertTrue("tracked " + limiter.trackedKeys(), limiter.trackedKeys() <= maxKeys + 8 * 10);
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveTtl() {
        new KeyedRateLimiter<String>(() -> new TokenBucketRateLimiter(1, 1), Duration.ZERO, 10);
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveMaxKeys() {
        new KeyedRateLimiter<String>(() -> new TokenBucketRateLimiter(1, 1), null, 0);
    }
}
