package com.adlab.settlement;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/** 마감을 보류했다. 아무것도 저장하지 않았다. */
public class SettlementHeldException extends RuntimeException {

    public enum Code { TOO_EARLY, OUT_OF_ORDER, UNPROCESSED_EVENTS, REVIEW_REQUIRED, IN_PROGRESS }

    /** {@code TOO_EARLY}의 details. */
    public record ClosableAt(Instant closableAt) {
    }

    /** {@code OUT_OF_ORDER}의 details. 먼저 마감할 날짜다. */
    public record NextDate(LocalDate nextDate) {
    }

    /**
     * {@code UNPROCESSED_EVENTS}의 details.
     *
     * @param counted 제한 시간 안에 세지 못했으면 {@code false}이고 {@code partitions}는 비어 있다
     */
    public record Unprocessed(boolean counted, List<PartitionCount> partitions) {
    }

    public record PartitionCount(int partition, long count) {
    }

    private final Code code;
    private final boolean retryable;
    private final transient Object details;

    private SettlementHeldException(Code code, String message, boolean retryable, Object details) {
        super(message);
        this.code = code;
        this.retryable = retryable;
        this.details = details;
    }

    static SettlementHeldException tooEarly(Instant closableAt) {
        return new SettlementHeldException(Code.TOO_EARLY, "아직 마감할 수 없는 날짜입니다", false,
                new ClosableAt(closableAt));
    }

    static SettlementHeldException outOfOrder(LocalDate nextDate) {
        return new SettlementHeldException(Code.OUT_OF_ORDER, "먼저 마감할 날짜가 있습니다: " + nextDate, false,
                new NextDate(nextDate));
    }

    static SettlementHeldException unprocessed(Unprocessed details) {
        return new SettlementHeldException(Code.UNPROCESSED_EVENTS, "아직 처리하지 않은 이벤트가 있습니다", true, details);
    }

    // 같은 요청을 그대로 다시 보내서는 통과하지 않는다
    static SettlementHeldException reviewRequired(ReviewDetails details) {
        return new SettlementHeldException(Code.REVIEW_REQUIRED, "확인해야 할 내용이 있습니다", false, details);
    }

    static SettlementHeldException inProgress() {
        return new SettlementHeldException(Code.IN_PROGRESS, "다른 마감이 진행 중입니다", true, null);
    }

    public Code code() {
        return code;
    }

    public boolean retryable() {
        return retryable;
    }

    public Object details() {
        return details;
    }
}
