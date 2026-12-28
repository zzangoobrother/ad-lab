package com.adlab.tracking.application;

import com.adlab.billing.LedgerRepository;
import com.adlab.billing.LedgerRepository.Charge;
import com.adlab.shared.AdMetrics;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import com.adlab.tracking.infrastructure.TrackingRepository;
import com.adlab.tracking.infrastructure.TrackingRepository.ServedSnapshot;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 수신 한 건을 한 트랜잭션에서 분류하고 과금한다.
 * 중복은 세 겹으로 막는다. 수신 위치, 이벤트 ID, 노출당 CHARGE 1건의 유니크 제약이다.
 * 충돌은 모두 {@code ON CONFLICT DO NOTHING}으로 받으므로 동시 처리에서도 예외가 나지 않는다.
 */
@Component
public class EventProcessor {

    private static final Duration CLOCK_SKEW = Duration.ofSeconds(5);
    private static final ZoneId BUSINESS_ZONE = ZoneId.of("Asia/Seoul");
    private static final String SUPPORTED_BILLING_POLICY = "CPM_V1";
    private static final String CURRENCY = "KRW";

    private record Resolution(Disposition disposition, String reason) {
    }

    private final TrackingRepository tracking;
    private final LedgerRepository ledger;
    private final Clock clock;
    private final TransactionTemplate transaction;
    private final AdMetrics metrics;

    EventProcessor(TrackingRepository tracking, LedgerRepository ledger, Clock clock,
            PlatformTransactionManager transactionManager, AdMetrics metrics) {
        this.metrics = metrics;
        this.tracking = tracking;
        this.ledger = ledger;
        this.clock = clock;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    public Disposition process(AcceptedEvent event, ReceiptPosition position) {
        Disposition disposition = transaction.execute(status -> {
            if (tracking.receiptExists(position)) {
                return Disposition.REPLAYED;
            }
            Resolution resolution;
            byte[] rawPayload = null;
            if (tracking.insertIdentity(event)) {
                resolution = settle(event);
            } else if (tracking.findPayloadHash(event.publisherId(), event.eventId()).equals(event.payloadHash())) {
                resolution = new Resolution(Disposition.DUPLICATE, null);
            } else {
                // 기존 식별 정보는 그대로 두므로, 충돌한 내용은 수신 기록에 남긴다
                resolution = new Resolution(Disposition.QUARANTINED, "PAYLOAD_CONFLICT");
                rawPayload = event.canonicalPayload().getBytes(StandardCharsets.UTF_8);
            }
            if (!tracking.insertReceipt(position, resolution.disposition(), event.publisherId(), event.eventId(),
                    rawPayload, resolution.reason(), event.receivedAt())) {
                // 확인한 뒤에 같은 위치를 다른 트랜잭션이 먼저 커밋했다. 여기서 한 일은 모두 버린다
                status.setRollbackOnly();
                return Disposition.REPLAYED;
            }
            return resolution.disposition();
        });
        // 커밋이 끝난 뒤에 센다. 롤백돼 다시 처리할 수신은 여기까지 오지 않는다
        metrics.eventProcessed(disposition.name());
        return disposition;
    }

    /** 이벤트로 해석할 수 없는 수신을 원문 그대로 격리한다. 같은 위치는 한 번만 남는다. */
    public void quarantineRaw(byte[] raw, String reason, ReceiptPosition position) {
        // text 열은 NUL을 담지 못한다. 그대로 넣으면 저장에 계속 실패해 파티션이 막힌다
        String storable = reason == null ? null : reason.replace('\u0000', '?');
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        boolean inserted = transaction.execute(status ->
                tracking.insertReceipt(position, Disposition.QUARANTINED, null, null, raw, storable, now));
        metrics.eventProcessed((inserted ? Disposition.QUARANTINED : Disposition.REPLAYED).name());
    }

    /** 식별 정보를 잠근 트랜잭션 안에서 부른다. 분류 결과를 식별 정보에 반영한다. */
    Disposition settleExisting(AcceptedEvent event) {
        return settle(event).disposition();
    }

    private Resolution settle(AcceptedEvent event) {
        Resolution resolution = resolve(event);
        tracking.updateState(event, resolution.disposition(), resolution.reason());
        return resolution;
    }

    // 시각 검증의 기준은 처리 시각이 아니라 받은 시각이다. 적체된 이벤트도 같은 결과가 나온다
    private Resolution resolve(AcceptedEvent event) {
        if (event.occurredAt().isAfter(event.receivedAt().plus(CLOCK_SKEW))) {
            return new Resolution(Disposition.QUARANTINED, "FUTURE_OCCURRED_AT");
        }
        Optional<ServedSnapshot> found = tracking.findServedSnapshot(event.impressionId());
        if (found.isEmpty()) {
            return new Resolution(Disposition.PENDING_MATCH, null);
        }
        ServedSnapshot snapshot = found.get();
        if (event.occurredAt().isBefore(snapshot.decidedAt().minus(CLOCK_SKEW))
                || event.occurredAt().isAfter(snapshot.playUntil().plus(CLOCK_SKEW))) {
            return new Resolution(Disposition.QUARANTINED, "OUTSIDE_PLAY_WINDOW");
        }
        if (event.type() == AdEventType.IMPRESSION) {
            return charge(event, snapshot);
        }
        return new Resolution(tracking.insertImpressionEvent(event)
                ? Disposition.METRIC_ONLY : Disposition.BUSINESS_DUPLICATE, null);
    }

    // 원장을 먼저 쓰고 노출 이벤트를 나중에 쓴다. 격리하는 경우에 노출 이벤트가 남지 않게 하기 위해서다.
    // 새 처리와 재처리가 모두 이 순서를 따르므로 서로 교착하지 않는다
    private Resolution charge(AcceptedEvent event, ServedSnapshot snapshot) {
        if (!SUPPORTED_BILLING_POLICY.equals(snapshot.billingPolicy())) {
            return new Resolution(Disposition.QUARANTINED, "UNSUPPORTED_BILLING_POLICY");
        }
        // 노출 1회 금액(milli-KRW)은 CPM(원)과 같은 값이다
        boolean charged = ledger.insertCharge(event.impressionId(), snapshot.cpmKrw(),
                event.occurredAt().atZone(BUSINESS_ZONE).toLocalDate(), snapshot.billingPolicy(), clock.instant());
        // business_date는 비교하지 않는다. 같은 노출의 이벤트가 자정 앞뒤로 다를 수 있고 먼저 과금한 것이 기준이다
        if (!charged && !ledger.findCharge(event.impressionId())
                .equals(new Charge(snapshot.cpmKrw(), CURRENCY, snapshot.billingPolicy()))) {
            return new Resolution(Disposition.QUARANTINED, "CHARGE_MISMATCH");
        }
        tracking.insertImpressionEvent(event);
        return new Resolution(charged ? Disposition.CHARGED : Disposition.BUSINESS_DUPLICATE, null);
    }
}
