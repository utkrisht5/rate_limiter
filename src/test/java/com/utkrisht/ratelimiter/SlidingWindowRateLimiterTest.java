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

public class SlidingWindowRateLimiterTest {

    // ---- exact log ----

    @Test
    public void logAllowsLimitThenRejects() {
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowLogRateLimiter(3, 1, TimeUnit.SECONDS, clock);
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void logPermitsFreeUpExactlyWhenTheyLeaveTheWindow() {
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowLogRateLimiter(2, 1, TimeUnit.SECONDS, clock);
        assertTrue(limiter.tryAcquire());          // t = 0
        clock.advance(600, TimeUnit.MILLISECONDS);
        assertTrue(limiter.tryAcquire());          // t = 600ms
        assertFalse(limiter.tryAcquire());         // window holds both

        clock.advance(400, TimeUnit.MILLISECONDS); // t = 1000ms: first permit leaves
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());         // second still inside until t = 1600ms
    }

    @Test
    public void logHasNoBoundaryBurst() {
        // A fixed window would allow 2 + 2 requests across a boundary. The sliding log must not.
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowLogRateLimiter(2, 1, TimeUnit.SECONDS, clock);
        clock.advance(900, TimeUnit.MILLISECONDS);
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        clock.advance(200, TimeUnit.MILLISECONDS); // 1.1s: a fixed window would have reset
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void logMultiPermitIsAllOrNothing() {
        RateLimiter limiter = new SlidingWindowLogRateLimiter(5, 1, TimeUnit.SECONDS, new FakeClock());
        assertTrue(limiter.tryAcquire(4));
        assertFalse(limiter.tryAcquire(2));
        assertTrue(limiter.tryAcquire(1));
    }

    // ---- approximate counter ----

    @Test
    public void counterAllowsLimitInOneWindowThenRejects() {
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowCounterRateLimiter(4, 1, TimeUnit.SECONDS, clock);
        for (int i = 0; i < 4; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void counterWeightsPreviousWindowByRemainingOverlap() {
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowCounterRateLimiter(10, 1, TimeUnit.SECONDS, clock);
        for (int i = 0; i < 10; i++) {
            assertTrue(limiter.tryAcquire()); // fill window 0
        }
        clock.advance(1500, TimeUnit.MILLISECONDS); // 50% into window 1
        // estimate = 10 * 0.5 + 0 = 5, so 5 more are allowed and the 6th is not
        for (int i = 0; i < 5; i++) {
            assertTrue("request " + i, limiter.tryAcquire());
        }
        assertFalse(limiter.tryAcquire());
    }

    @Test
    public void counterForgetsEverythingAfterAnEmptyWindow() {
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowCounterRateLimiter(3, 1, TimeUnit.SECONDS, clock);
        assertTrue(limiter.tryAcquire(3));
        assertFalse(limiter.tryAcquire());
        clock.advance(3, TimeUnit.SECONDS);
        assertTrue(limiter.tryAcquire(3));
    }

    @Test
    public void counterNeverOverGrantsUnderContention() throws Exception {
        final int limit = 500;
        final int threads = 16;
        FakeClock clock = new FakeClock(); // frozen inside one window
        RateLimiter limiter = new SlidingWindowCounterRateLimiter(limit, 1, TimeUnit.SECONDS, clock);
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
                for (int i = 0; i < 400; i++) {
                    if (limiter.tryAcquire()) {
                        granted.incrementAndGet();
                    }
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(limit, granted.get());
    }

    @Test
    public void logNeverOverGrantsUnderContention() throws Exception {
        final int limit = 500;
        final int threads = 16;
        FakeClock clock = new FakeClock();
        RateLimiter limiter = new SlidingWindowLogRateLimiter(limit, 1, TimeUnit.SECONDS, clock);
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
                for (int i = 0; i < 400; i++) {
                    if (limiter.tryAcquire()) {
                        granted.incrementAndGet();
                    }
                }
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(limit, granted.get());
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveLimit() {
        new SlidingWindowLogRateLimiter(0, 1, TimeUnit.SECONDS);
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveWindow() {
        new SlidingWindowCounterRateLimiter(1, 0, TimeUnit.SECONDS);
    }
}
