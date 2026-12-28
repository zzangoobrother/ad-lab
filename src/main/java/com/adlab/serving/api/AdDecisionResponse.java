package com.adlab.serving.api;

import com.adlab.serving.domain.AdSource;
import com.adlab.serving.domain.Outcome;
import com.adlab.serving.domain.Placement;
import java.time.Instant;
import java.util.List;

/** 재생에 필요한 값만 담는다. 단가와 캠페인 같은 운영용 스냅샷은 노출하지 않는다. */
public record AdDecisionResponse(
        String decisionId,
        Outcome outcome,
        String reason,
        Instant playUntil,
        List<Ad> ads,
        int remainingDurationSec,
        Placement.Fallback fallback) {

    public record Ad(
            int slotIndex,
            String impressionId,
            AdSource source,
            int durationSec,
            String mediaRef,
            String trackingToken) {
    }
}
