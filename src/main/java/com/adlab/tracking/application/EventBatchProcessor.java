package com.adlab.tracking.application;

import static com.adlab.tracking.application.EventProcessor.CHARGE_MISMATCH;

import com.adlab.billing.LedgerRepository;
import com.adlab.billing.LedgerRepository.Charge;
import com.adlab.billing.LedgerRepository.NewCharge;
import com.adlab.shared.AdMetrics;
import com.adlab.tracking.application.EventProcessor.Resolution;
import com.adlab.tracking.application.EventProcessor.Screening;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.Disposition;
import com.adlab.tracking.domain.ReceiptPosition;
import com.adlab.tracking.infrastructure.TrackingRepository;
import com.adlab.tracking.infrastructure.TrackingRepository.EventKey;
import com.adlab.tracking.infrastructure.TrackingRepository.ImpressionKey;
import com.adlab.tracking.infrastructure.TrackingRepository.Receipt;
import com.adlab.tracking.infrastructure.TrackingRepository.ServedSnapshot;
import com.adlab.tracking.infrastructure.TrackingRepository.StateChange;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 수신 여러 건을 한 트랜잭션에서 분류하고 과금한다. SQL 실행 횟수는 건수와 무관하다.
 * 판정 규칙은 {@link EventProcessor}의 것을 그대로 쓰며, 처리하는 동안 다른 트랜잭션이 관련 행을 바꾸지
 * 않으면 한 건씩 처리한 것과 결과가 같다. "먼저"는 입력 순서다.
 *
 * <p>어떤 예외든 나면 전체가 롤백된다. 부르는 쪽은 같은 입력을 {@link EventProcessor}로 한 건씩 처리한다.
 *
 * <p>INSERT에서 충돌한 기존 행은 반드시 별도의 SELECT 문으로 읽는다. 한 문장으로 합치면 충돌을 기다리는
 * 동안 커밋된 행이 보이지 않는다.
 */
@Component
public class EventBatchProcessor {

    /** 해석한 이벤트이거나, 해석하지 못한 원문과 이유다. */
    public record Input(ReceiptPosition position, AcceptedEvent event, byte[] raw, String reason) {

        public static Input of(AcceptedEvent event, ReceiptPosition position) {
            return new Input(position, event, null, null);
        }

        public static Input invalid(byte[] raw, String reason, ReceiptPosition position) {
            return new Input(position, null, raw, reason);
        }
    }

    private final TrackingRepository tracking;
    private final LedgerRepository ledger;
    private final Clock clock;
    private final TransactionTemplate transaction;
    private final AdMetrics metrics;

    EventBatchProcessor(TrackingRepository tracking, LedgerRepository ledger, Clock clock,
            PlatformTransactionManager transactionManager, AdMetrics metrics) {
        this.tracking = tracking;
        this.ledger = ledger;
        this.clock = clock;
        this.transaction = new TransactionTemplate(transactionManager);
        this.metrics = metrics;
    }

    /** @return 입력 순서대로의 분류 결과 */
    public List<Disposition> process(List<Input> inputs) {
        List<Disposition> results = transaction.execute(status -> apply(inputs));
        // 커밋이 끝난 뒤에 센다
        results.forEach(disposition -> metrics.eventProcessed(disposition.name()));
        return results;
    }

    // 각 단계는 앞 단계에서 판정이 끝나지 않은(resolutions가 null인) 입력만 다룬다
    private List<Disposition> apply(List<Input> inputs) {
        Resolution[] resolutions = new Resolution[inputs.size()];
        markReplayed(inputs, resolutions);
        markUnreadable(inputs, resolutions);
        List<Integer> claimed = claim(inputs, resolutions);
        settle(inputs, claimed, resolutions);
        insertReceipts(inputs, resolutions);
        List<Disposition> results = new ArrayList<>(inputs.size());
        for (Resolution resolution : resolutions) {
            results.add(resolution.disposition());
        }
        return results;
    }

    private void markReplayed(List<Input> inputs, Resolution[] resolutions) {
        Set<ReceiptPosition> seen = new HashSet<>(
                tracking.findReceiptPositions(inputs.stream().map(Input::position).toList()));
        for (int i = 0; i < inputs.size(); i++) {
            if (!seen.add(inputs.get(i).position())) {
                resolutions[i] = new Resolution(Disposition.REPLAYED, null);
            }
        }
    }

    private void markUnreadable(List<Input> inputs, Resolution[] resolutions) {
        for (int i = 0; i < inputs.size(); i++) {
            Input input = inputs.get(i);
            if (resolutions[i] == null && input.event() == null) {
                resolutions[i] = new Resolution(
                        Disposition.QUARANTINED, EventProcessor.storable(input.reason()), input.raw());
            }
        }
    }

    /**
     * 이벤트 ID를 선점한다. 선점하지 못한 것과 묶음 안에서 뒤에 온 같은 ID는 여기서 판정을 끝낸다.
     *
     * @return 선점한 입력의 번호(입력 순서)
     */
    private List<Integer> claim(List<Input> inputs, Resolution[] resolutions) {
        Map<EventKey, Integer> firsts = new LinkedHashMap<>();
        for (int i = 0; i < inputs.size(); i++) {
            if (resolutions[i] == null) {
                firsts.putIfAbsent(EventKey.of(inputs.get(i).event()), i);
            }
        }
        if (firsts.isEmpty()) {
            return List.of();
        }
        Set<EventKey> claimedKeys = tracking.insertIdentities(
                firsts.values().stream().map(i -> inputs.get(i).event()).toList());

        Map<EventKey, String> hashes = new HashMap<>();
        List<EventKey> taken = firsts.keySet().stream().filter(key -> !claimedKeys.contains(key)).toList();
        if (!taken.isEmpty()) {
            hashes.putAll(tracking.findPayloadHashes(taken));
            require(hashes.size() == taken.size(), "충돌한 식별 정보를 모두 읽지 못했습니다");
        }

        List<Integer> claimed = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            if (resolutions[i] != null) {
                continue;
            }
            AcceptedEvent event = inputs.get(i).event();
            EventKey key = EventKey.of(event);
            if (claimedKeys.contains(key) && firsts.get(key) == i) {
                claimed.add(i);
                hashes.put(key, event.payloadHash());
            } else {
                // 선점한 ID의 뒤 입력은 앞에서 hash를 넣은 뒤에 여기로 온다
                resolutions[i] = EventProcessor.resend(hashes.get(key), event);
            }
        }
        return claimed;
    }

    /** 선점한 이벤트를 판정하고 원장, 노출 이벤트, 식별 상태를 저장한다. */
    private void settle(List<Input> inputs, List<Integer> claimed, Resolution[] resolutions) {
        if (claimed.isEmpty()) {
            return;
        }
        Map<String, ServedSnapshot> snapshots = tracking.findServedSnapshots(
                claimed.stream().map(i -> inputs.get(i).event().impressionId()).distinct().toList());
        List<Integer> billable = new ArrayList<>();
        for (int i : claimed) {
            AcceptedEvent event = inputs.get(i).event();
            Screening screening = EventProcessor.screen(event,
                    impressionId -> Optional.ofNullable(snapshots.get(impressionId)));
            resolutions[i] = screening.resolution();
            if (resolutions[i] == null && event.type() == AdEventType.IMPRESSION) {
                billable.add(i);
            }
        }
        // 원장을 노출 이벤트보다 먼저 쓴다. 한 건 처리와 같은 순서다
        charge(inputs, billable, snapshots, resolutions);
        recordImpressionEvents(inputs, claimed, resolutions);
        tracking.updateStates(claimed.stream()
                .map(i -> new StateChange(EventKey.of(inputs.get(i).event()),
                        resolutions[i].disposition(), resolutions[i].reason()))
                .toList());
    }

    private void charge(List<Input> inputs, List<Integer> billable, Map<String, ServedSnapshot> snapshots,
            Resolution[] resolutions) {
        if (billable.isEmpty()) {
            return;
        }
        Map<String, Integer> firsts = new LinkedHashMap<>();
        billable.forEach(i -> firsts.putIfAbsent(inputs.get(i).event().impressionId(), i));
        Set<String> chargedNow = ledger.insertCharges(firsts.values().stream()
                .map(i -> {
                    AcceptedEvent event = inputs.get(i).event();
                    ServedSnapshot snapshot = snapshots.get(event.impressionId());
                    return new NewCharge(event.impressionId(), snapshot.cpmKrw(),
                            EventProcessor.businessDate(event), snapshot.billingPolicy());
                })
                .toList(), clock.instant());

        List<String> existingIds = firsts.keySet().stream().filter(id -> !chargedNow.contains(id)).toList();
        Map<String, Charge> existing = existingIds.isEmpty() ? Map.of() : ledger.findCharges(existingIds);
        require(existing.size() == existingIds.size(), "충돌한 과금을 모두 읽지 못했습니다");

        for (int i : billable) {
            String impressionId = inputs.get(i).event().impressionId();
            Charge expected = EventProcessor.expectedCharge(snapshots.get(impressionId));
            // 이번에 넣은 과금은 같은 스냅샷에서 나온 값이므로 비교할 것이 없다
            if (!chargedNow.contains(impressionId) && !existing.get(impressionId).equals(expected)) {
                resolutions[i] = CHARGE_MISMATCH;
            } else {
                resolutions[i] = EventProcessor.charged(
                        chargedNow.contains(impressionId) && firsts.get(impressionId) == i);
            }
        }
    }

    // 과금에서 격리되지 않은 IMPRESSION(판정이 있다)과 지표 이벤트(판정이 아직 없다)가 후보다
    private void recordImpressionEvents(List<Input> inputs, List<Integer> claimed, Resolution[] resolutions) {
        Map<ImpressionKey, Integer> firsts = new LinkedHashMap<>();
        for (int i : claimed) {
            Resolution resolution = resolutions[i];
            if (resolution == null || resolution.disposition() == Disposition.CHARGED
                    || resolution.disposition() == Disposition.BUSINESS_DUPLICATE) {
                firsts.putIfAbsent(ImpressionKey.of(inputs.get(i).event()), i);
            }
        }
        if (firsts.isEmpty()) {
            return;
        }
        Set<ImpressionKey> inserted = tracking.insertImpressionEvents(
                firsts.values().stream().map(i -> inputs.get(i).event()).toList());
        for (int i : claimed) {
            if (resolutions[i] == null) {
                ImpressionKey key = ImpressionKey.of(inputs.get(i).event());
                resolutions[i] = EventProcessor.metric(inserted.contains(key) && firsts.get(key) == i);
            }
        }
    }

    private void insertReceipts(List<Input> inputs, Resolution[] resolutions) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        List<Receipt> receipts = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            Resolution resolution = resolutions[i];
            if (resolution.disposition() == Disposition.REPLAYED) {
                continue;
            }
            AcceptedEvent event = inputs.get(i).event();
            receipts.add(new Receipt(inputs.get(i).position(), resolution.disposition(),
                    event == null ? null : event.publisherId(),
                    event == null ? null : event.eventId(),
                    resolution.rawPayload(), resolution.reason(),
                    event == null ? now : event.receivedAt()));
        }
        if (!receipts.isEmpty()) {
            // 확인한 뒤에 같은 위치를 다른 트랜잭션이 먼저 커밋했다
            require(tracking.insertReceipts(receipts) == receipts.size(), "같은 수신 위치를 먼저 처리했습니다");
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
