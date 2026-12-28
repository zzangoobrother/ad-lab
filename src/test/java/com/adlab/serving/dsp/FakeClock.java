package com.adlab.serving.dsp;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** 테스트가 정하는 시계. 읽을 때마다 step만큼 흐른다. */
final class FakeClock implements LongSupplier {

    private final AtomicLong now = new AtomicLong();
    private volatile long step;

    void set(long nanos, long newStep) {
        now.set(nanos);
        step = newStep;
    }

    void reset() {
        set(0, 0);
    }

    @Override
    public long getAsLong() {
        return now.getAndAdd(step);
    }
}
