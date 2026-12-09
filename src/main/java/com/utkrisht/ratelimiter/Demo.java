package com.utkrisht.ratelimiter;

import java.util.concurrent.TimeUnit;

/** Small runnable demo: {@code java -cp target/classes com.utkrisht.ratelimiter.Demo}. */
public final class Demo {

    public static void main(String[] args) throws InterruptedException {
        // Burst of 5, then 2 requests per second.
        RateLimiter bucket = new TokenBucketRateLimiter(5, 2);
        System.out.println("Token bucket (capacity 5, refill 2/s):");
        for (int i = 1; i <= 8; i++) {
            print("request " + i, bucket.acquire());
        }
        Thread.sleep(1000);
        print("after 1s", bucket.acquire());

        // 3 requests per 1 second window, exact.
        RateLimiter window = new SlidingWindowLogRateLimiter(3, 1, TimeUnit.SECONDS);
        System.out.println("Sliding window log (3 per second):");
        for (int i = 1; i <= 5; i++) {
            print("request " + i, window.acquire());
        }

        // Independent limits per user.
        KeyedRateLimiter<String> perUser =
                new KeyedRateLimiter<>(() -> new TokenBucketRateLimiter(2, 1));
        System.out.println("Per-user limiting (burst 2):");
        for (String user : new String[] {"alice", "alice", "alice", "bob"}) {
            print(user, perUser.acquire(user));
        }
    }

    private static void print(String label, Decision d) {
        if (d.allowed()) {
            System.out.printf("  %-10s -> ALLOWED  (remaining %d)%n", label, d.remaining());
        } else {
            System.out.printf("  %-10s -> REJECTED (retry in %d ms)%n", label,
                    TimeUnit.NANOSECONDS.toMillis(d.retryAfterNanos()));
        }
    }
}
