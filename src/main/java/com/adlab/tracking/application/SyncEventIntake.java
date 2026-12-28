package com.adlab.tracking.application;

import com.adlab.shared.ConditionalOnRole;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.ReceiptPosition;
import com.adlab.tracking.infrastructure.TrackingRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

/** 요청 스레드에서 바로 처리하는 수락 방식. 커밋까지 끝나야 반환한다. */
@Component
@ConditionalOnRole("collector")
@ConditionalOnProperty(name = "adlab.intake", havingValue = "sync")
public class SyncEventIntake implements EventIntake {

    private static final String SOURCE_LOG = "sync";

    private final EventProcessor processor;
    private final TrackingRepository tracking;

    SyncEventIntake(EventProcessor processor, TrackingRepository tracking) {
        this.processor = processor;
        this.tracking = tracking;
    }

    @Override
    public void accept(AcceptedEvent event) {
        try {
            processor.process(event, new ReceiptPosition(SOURCE_LOG, 0, tracking.nextSyncOffset()));
        } catch (DataAccessException | TransactionException e) {
            // 연결 실패와 커밋 실패는 TransactionException으로 온다
            throw new IntakeUnavailableException("이벤트를 저장하지 못했습니다", e);
        }
    }
}
