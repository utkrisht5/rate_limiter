package com.utkrisht.ratelimiter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class TokenBucketRateLimiterTest {

    @Test
    public void allowsBurstUpToCapacityThenRejects() {
        FakeClock clock = new FakeClock();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5, 1, clock);
        for (int i = 0; i < 5; i++) {
            assertTrue("request " + i, limiter.tryAcquire());
        }
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void refillsAtConfiguredRate() {
        FakeClock clock = new FakeClock();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(2, 2, clock); // 2 tokens/sec
        assertTrue(limiter.tryAcquire(2));
        assertFalse(limiter.tryAcquire());

        clock.advance(500, TimeUnit.MILLISECONDS); // +1 token
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void neverRefillsPastCapacity() {
        FakeClock clock = new FakeClock();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3, 10, clock);
        clock.advance(1, TimeUnit.HOURS);
        assertEquals(3.0, limiter.availablePermits(), 1e-9);
        assertTrue(limiter.tryAcquire(3));
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void multiPermitRequestsAreAllOrNothing() {
        FakeClock clock = new FakeClock();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5, 1, clock);
        assertTrue(limiter.tryAcquire(3));
        assertFalse(limiter.tryAcquire(3)); // only 2 left, must not consume them
        assertTrue(limiter.tryAcquire(2));  // the 2 were still there
    }

    @Test
    public void requestLargerThanCapacityNeverSucceeds() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5, 1, new FakeClock());
        assertFalse(limiter.tryAcquire(6));
    }

    @Test
    public void survivesNegativeAndWrappedNanoTime() {
        FakeClock clock = new FakeClock(Long.MAX_VALUE - 1_000_000L);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(1, 1000, clock);
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
        clock.advance(2, TimeUnit.MILLISECONDS); // crosses Long.MAX_VALUE into negatives
        assertTrue(limiter.tryAcquire());
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveCapacity() {
        new TokenBucketRateLimiter(0, 1);
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveRefillRate() {
        new TokenBucketRateLimiter(1, 0);
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositivePermits() {
        new TokenBucketRateLimiter(1, 1).tryAcquire(0);
    }

    /** With a frozen clock exactly {@code capacity} requests may succeed, however many threads race. */
    @Test
    public void neverOverGrantsUnderContention() throws Exception {
        final int capacity = 1000;
        final int threads = 16;
        final int attemptsPerThread = 500; // 8000 attempts for 1000 tokens
        FakeClock clock = new FakeClock(); // frozen: no refill
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(capacity, 1, clock);

        AtomicInteger granted = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < attemptsPerThread; i++) {
                    if (limiter.tryAcquire()) {
                        granted.incrementAndGet();
                    }
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue("threads did not finish", pool.awaitTermination(30, TimeUnit.SECONDS));

        assertEquals(capacity, granted.get());
    }
}
