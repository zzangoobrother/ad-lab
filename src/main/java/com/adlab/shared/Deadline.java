package com.adlab.shared;

import java.time.Duration;

/** 요청 하나의 시간 예산. 벽시계 변경에 영향받지 않도록 {@link System#nanoTime}으로 잰다. */
public final class Deadline {

    private final long expiresAtNanos;

    private Deadline(long expiresAtNanos) {
        this.expiresAtNanos = expiresAtNanos;
    }

    public static Deadline after(Duration budget) {
        return new Deadline(System.nanoTime() + budget.toNanos());
    }

    /** 남은 시간. 지났으면 0이다. */
    public Duration remaining() {
        return Duration.ofNanos(Math.max(0, expiresAtNanos - System.nanoTime()));
    }

    public boolean expired() {
        return remaining().isZero();
    }
}
