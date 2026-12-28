package com.adlab.serving.domain;

/** 결정 시점의 광고 조건 스냅샷({@code served_ad} 한 행). */
public record DecidedAd(
        String impressionId,
        int slotIndex,
        AdSource source,
        String campaignRef,
        String creativeRef,
        long cpmKrw,
        String mediaRef,
        int durationSec) {
}
