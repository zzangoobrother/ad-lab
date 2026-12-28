package com.adlab.serving.domain;

import java.time.Instant;
import java.util.List;

/** 한 번 저장하면 바꾸지 않는 광고 결정({@code ad_decision}과 그 광고들). */
public record Decision(
        String decisionId,
        String sessionId,
        String breakId,
        String fingerprint,
        Outcome outcome,
        String reason,
        Instant decidedAt,
        Instant playUntil,
        Instant receiveUntil,
        int remainingSec,
        Placement.Fallback fallback,
        String signingKeyId,
        List<DecidedAd> ads) {

    public Decision {
        ads = List.copyOf(ads);
    }
}
