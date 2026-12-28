package com.adlab.tracking.application;

import com.adlab.shared.AdMetrics;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.infrastructure.TrackingRepository;
import java.util.Optional;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 결정 스냅샷이 없어 미뤄 둔 이벤트를 다시 처리한다.
 * 결과는 식별 정보의 상태에만 반영하고, 처음 받은 때의 수신 기록은 바꾸지 않는다.
 */
@Component
public class PendingReplayer {

    private final EventProcessor processor;
    private final TrackingRepository tracking;
    private final TransactionTemplate transaction;

    private final AdMetrics metrics;

    PendingReplayer(EventProcessor processor, TrackingRepository tracking,
            PlatformTransactionManager transactionManager, AdMetrics metrics) {
        this.metrics = metrics;
        this.processor = processor;
        this.tracking = tracking;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    /**
     * 한 건씩 별도 트랜잭션으로 최대 {@code limit}건 처리한다. 중간에 실패해도 앞의 결과는 남는다.
     *
     * @return PENDING_MATCH를 벗어난 건수
     */
    public int replay(int limit) {
        int replayed = 0;
        while (replayed < limit && replayOne()) {
            replayed++;
        }
        return replayed;
    }

    private boolean replayOne() {
        Disposition result = transaction.execute(status -> {
            Optional<AcceptedEvent> pending = tracking.lockNextMatchablePending();
            return pending.map(processor::settleExisting).orElse(null);
        });
        // 결정이 있는 행만 가져오므로 다시 미매칭일 수 없다. 그렇다면 같은 행을 되풀이하지 않게 멈춘다
        if (result == null || result == Disposition.PENDING_MATCH) {
            return false;
        }
        metrics.eventProcessed(result.name());
        return true;
    }
}
