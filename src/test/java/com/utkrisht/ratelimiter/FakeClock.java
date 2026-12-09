package com.utkrisht.ratelimiter;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** Manually advanced clock so tests never sleep. */
final class FakeClock implements LongSupplier {

    private final AtomicLong nanos;

    FakeClock(long startNanos) {
        this.nanos = new AtomicLong(startNanos);
    }

    FakeClock() {
        this(0L);
    }

    void advance(long amount, TimeUnit unit) {
        nanos.addAndGet(unit.toNanos(amount));
    }

    @Override
    public long getAsLong() {
        return nanos.get();
    }
}
