package com.adlab.shared;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 광고 결정, DSP 호출, 이벤트 수락과 처리의 지표.
 * 태그 값은 여기 적은 목록 안에서만 나가고(그 밖은 other) ID, 토큰, 예외 메시지는 태그로 쓰지 않는다.
 * 기록에 실패해도 호출한 쪽의 결과는 바뀌지 않는다.
 */
@Component
public class AdMetrics {

    private static final Logger log = LoggerFactory.getLogger(AdMetrics.class);
    private static final String NONE = "none";
    private static final String OTHER = "other";

    // 결정에서 나올 수 있는 outcome별 reason
    private static final Map<String, List<String>> DECISION_REASONS = Map.of(
            "FILLED", List.of(NONE),
            "PARTIAL", List.of("INSUFFICIENT_ELIGIBLE_ADS", "DSP_NO_BID", "DSP_TIMEOUT", "DSP_ERROR",
                    "DSP_INVALID", "DSP_REJECTED"),
            "NO_FILL", List.of("NO_ELIGIBLE_AD", "PLACEMENT_CHANGED", "DSP_NO_BID", "DSP_TIMEOUT", "DSP_ERROR",
                    "DSP_INVALID", "DSP_REJECTED"),
            "error", List.of("UNKNOWN_PLACEMENT", "PLACEMENT_MISMATCH", "DECISION_CONFLICT", "DECISION_EXPIRED",
                    "DECISION_UNAVAILABLE", "INTERNAL_ERROR"));
    private static final List<String> DSP_RESULTS = List.of(
            "bid", "no_bid", "timeout", "error", "invalid", "bulkhead", "circuit_open", "no_time");
    private static final List<String> INTAKE_RESULTS = List.of(
            "accepted", "unavailable", "overloaded", "rejected", OTHER);
    private static final List<String> DISPOSITIONS = List.of("REPLAYED", "DUPLICATE", "QUARANTINED",
            "PENDING_MATCH", "METRIC_ONLY", "CHARGED", "BUSINESS_DUPLICATE");

    private record DecisionKey(String outcome, String reason) {
    }

    private final MeterRegistry registry;
    // 호출마다 builder를 돌리지 않도록 만들어 둔다. 목록 밖(other)의 조합만 처음 나올 때 더한다
    private final Map<DecisionKey, Timer> decisions = new ConcurrentHashMap<>();
    private final Map<String, Timer> dspCalls = new ConcurrentHashMap<>();
    private final Map<String, Timer> intakes = new ConcurrentHashMap<>();
    private final Map<String, Counter> processed = new ConcurrentHashMap<>();
    private volatile DistributionSummary inflight;

    public AdMetrics(MeterRegistry registry) {
        this.registry = registry;
        DECISION_REASONS.forEach((outcome, reasons) -> reasons.forEach(
                reason -> safely(() -> decisionTimer(new DecisionKey(outcome, reason)))));
        DSP_RESULTS.forEach(result -> safely(() -> dspTimer(result)));
        INTAKE_RESULTS.forEach(result -> safely(() -> intakeTimer(result)));
        DISPOSITIONS.forEach(disposition -> safely(() -> processedCounter(disposition)));
        safely(this::inflightSummary);
    }

    /** 지표를 내보내지 않는 곳(직접 생성하는 객체)에서 쓴다. */
    public static AdMetrics disabled() {
        return new AdMetrics(new SimpleMeterRegistry());
    }

    /** @param reason 사유가 없으면(FILLED) {@code null} */
    public void decision(String outcome, String reason, long nanos) {
        safely(() -> {
            String boundedOutcome = outcome != null && DECISION_REASONS.containsKey(outcome) ? outcome : OTHER;
            String boundedReason = bounded(
                    DECISION_REASONS.getOrDefault(boundedOutcome, List.of()), reason == null ? NONE : reason);
            decisionTimer(new DecisionKey(boundedOutcome, boundedReason)).record(nanos, TimeUnit.NANOSECONDS);
        });
    }

    public void dspCall(String result, long nanos) {
        safely(() -> dspTimer(bounded(DSP_RESULTS, result)).record(nanos, TimeUnit.NANOSECONDS));
    }

    /** 호출을 시작할 때의 동시 호출 수. 짧은 순간의 최댓값도 max에 남는다. */
    public void dspInflight(int calls) {
        safely(() -> inflightSummary().record(calls));
    }

    public void eventIntake(String result, long nanos) {
        safely(() -> intakeTimer(bounded(INTAKE_RESULTS, result)).record(nanos, TimeUnit.NANOSECONDS));
    }

    /** 커밋이 끝난 처리 결과만 센다. */
    public void eventProcessed(String disposition) {
        safely(() -> processedCounter(bounded(DISPOSITIONS, disposition)).increment());
    }

    private Timer decisionTimer(DecisionKey key) {
        return decisions.computeIfAbsent(key,
                k -> timer("adlab.decision", "outcome", k.outcome(), "reason", k.reason()));
    }

    private Timer dspTimer(String result) {
        return dspCalls.computeIfAbsent(result, r -> timer("adlab.dsp.call", "result", r));
    }

    private Timer intakeTimer(String result) {
        return intakes.computeIfAbsent(result, r -> timer("adlab.event.intake", "result", r));
    }

    private Counter processedCounter(String disposition) {
        return processed.computeIfAbsent(disposition,
                d -> Counter.builder("adlab.event.processed").tag("disposition", d).register(registry));
    }

    private DistributionSummary inflightSummary() {
        DistributionSummary summary = inflight;
        if (summary == null) {
            summary = DistributionSummary.builder("adlab.dsp.inflight").register(registry);
            inflight = summary;
        }
        return summary;
    }

    // 측정에서 p50/p95/p99를 계산할 수 있게 히스토그램 버킷을 내보낸다
    private Timer timer(String name, String... tags) {
        return Timer.builder(name).tags(tags).publishPercentileHistogram().register(registry);
    }

    private static String bounded(List<String> allowed, String value) {
        return value != null && allowed.contains(value) ? value : OTHER;
    }

    private static void safely(Runnable recording) {
        try {
            recording.run();
        } catch (RuntimeException e) {
            log.warn("지표 기록 실패 cause={}", e.getClass().getName());
        }
    }
}
