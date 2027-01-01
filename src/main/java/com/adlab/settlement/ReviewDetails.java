package com.adlab.settlement;

import java.util.List;

/**
 * {@code REVIEW_REQUIRED}의 details. 확인할 내용과, 확인했다고 알릴 때 보낼 토큰이다.
 *
 * @param issues 미해결 수신 기록의 종류별 건수. 영향이 없는 것({@code NONE})도 담는다
 * @param estimatedMilliKrw 결정 단가를 아는 미과금 노출의 예상 금액. 노출마다 한 번만 더한다
 * @param unknownAmountCount 금액을 알 수 없는 수신 기록 수
 * @param replacedSourceLogs 처리 여부를 알 수 없는 이전 토픽
 */
public record ReviewDetails(
        String reviewToken,
        List<IssueCount> issues,
        long estimatedMilliKrw,
        long unknownAmountCount,
        List<LostMessages> lostMessages,
        List<String> replacedSourceLogs) {

    public record IssueCount(String state, String reason, String impact, long count) {
    }

    public record LostMessages(int partition, long count) {
    }
}
