package com.adlab.settlement;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * 확정한 일별 정산. 금액은 milli-KRW이고 {@code totalKrw}만 원이다.
 *
 * @param lateCharges 이 날짜보다 앞선 업무일의 과금
 * @param lostMessages 처리하기 전에 지워진 메시지 수
 */
public record Statement(
        LocalDate businessDate,
        Amount charges,
        Amount lateCharges,
        Amount adjustments,
        long totalMilliKrw,
        long totalKrw,
        long roundingMilliKrw,
        Unresolved unresolved,
        long lostMessages,
        List<String> replacedSourceLogs,
        String reviewNote,
        Instant finalizedAt) {

    public record Amount(long count, long milliKrw) {
    }

    public record Unresolved(long count, long estimatedMilliKrw, long unknownAmountCount) {
    }
}
