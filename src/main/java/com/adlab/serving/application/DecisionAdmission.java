package com.adlab.serving.application;

import com.adlab.shared.Deadline;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 결정의 DB 구간 동시 실행 수를 제한한다.
 * 연결 풀의 대기 시간 최솟값(250ms)이 예산보다 커서, 풀 앞에서 남은 예산만큼만 기다린다.
 */
@Component
public class DecisionAdmission {

    private final Semaphore permits;

    DecisionAdmission(@Value("${adlab.serving.db-concurrency:16}") int concurrency) {
        this.permits = new Semaphore(concurrency, true);
    }

    /** 자리를 얻어 실행한다. 예산 안에 얻지 못하면 503이다. */
    public <T> T run(Deadline deadline, Supplier<T> work) {
        try {
            if (!permits.tryAcquire(deadline.remaining().toNanos(), TimeUnit.NANOSECONDS)) {
                throw DecisionErrors.unavailable(null);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw DecisionErrors.unavailable(e);
        }
        try {
            DecisionErrors.requireBudget(deadline);
            return work.get();
        } finally {
            permits.release();
        }
    }

    int availablePermits() {
        return permits.availablePermits();
    }
}
