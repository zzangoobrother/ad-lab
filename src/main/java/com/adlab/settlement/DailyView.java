package com.adlab.settlement;

import java.time.LocalDate;
import java.util.List;

/** 날짜 하나의 현황. 확정했으면 저장한 정산, 아니면 지금 원장으로 계산한 값이다. */
public sealed interface DailyView {

    record Finalized(Statement statement) implements DailyView {
    }

    /**
     * 확정 전 현황. 아무것도 저장하지 않는다.
     *
     * @param charges 업무일이 이 날짜이고 아직 어느 정산에도 배정되지 않은 과금
     * @param adjustments 업무일이 이 날짜이고 아직 배정되지 않은 정정
     * @param unsettledEarlier 이 날짜보다 앞선 업무일의 배정되지 않은 원장 행
     * @param issues 미해결 수신 기록의 종류별 건수
     */
    record Provisional(
            LocalDate businessDate,
            Statement.Amount charges,
            Statement.Amount adjustments,
            long totalMilliKrw,
            long totalKrw,
            long roundingMilliKrw,
            Statement.Unresolved unresolved,
            Statement.Amount unsettledEarlier,
            List<ReviewDetails.IssueCount> issues) implements DailyView {
    }
}
