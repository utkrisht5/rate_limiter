package com.utkrisht.ratelimiter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Rough multi-threaded throughput check. Not a rigorous benchmark (use JMH for that), but good
 * enough to compare the algorithms on your own machine.
 *
 * <pre>java -cp target/classes com.utkrisht.ratelimiter.Benchmark [threads] [seconds]</pre>
 */
public final class Benchmark {

    public static void main(String[] args) throws Exception {
        int threads = args.length > 0 ? Integer.parseInt(args[0]) : Runtime.getRuntime().availableProcessors();
        int seconds = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        System.out.printf("threads=%d, duration=%ds per limiter (after a warm-up)%n", threads, seconds);

        // Limits are huge so the limiter allows nearly everything: we measure its overhead.
        run("token bucket (CAS)", new TokenBucketRateLimiter(Long.MAX_VALUE / 4, 1e12), threads, seconds);
        run("sliding window counter", new SlidingWindowCounterRateLimiter(Integer.MAX_VALUE, 1, TimeUnit.SECONDS), threads, seconds);
        run("sliding window log", new SlidingWindowLogRateLimiter(Integer.MAX_VALUE, 1, TimeUnit.MILLISECONDS), threads, seconds);
    }

    private static void run(String name, RateLimiter limiter, int threads, int seconds) throws Exception {
        measure(limiter, threads, 1); // warm-up so the JIT has compiled the hot path
        long ops = measure(limiter, threads, seconds);
        System.out.printf("%-26s %,12d ops/sec%n", name, ops / seconds);
    }

    private static long measure(RateLimiter limiter, int threads, int seconds) throws Exception {
        LongAdder total = new LongAdder();
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        long[] deadline = new long[1];
        Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            workers[t] = new Thread(() -> {
                ready.countDown();
                try {
                    go.await();
                } catch (InterruptedException e) {
                    return;
                }
                long count = 0;
                while (System.nanoTime() < deadline[0]) {
                    limiter.tryAcquire();
                    count++;
                }
                total.add(count);
            });
            workers[t].start();
        }
        ready.await();
        deadline[0] = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        go.countDown();
        for (Thread w : workers) {
            w.join();
        }
        return total.sum();
    }
}
