package com.adlab.serving.domain;

/** 한 광고 구간에 넣을 수 있는 광고 수와 길이 합의 상한. */
public record SlotLimits(int maxAds, int maxDurationSec) {

    /** 요청값과 지면 상한 중 작은 값. */
    public static SlotLimits of(int requestedAds, int requestedDurationSec, Placement placement) {
        return new SlotLimits(
                Math.min(requestedAds, placement.maxAds()),
                Math.min(requestedDurationSec, placement.maxDurationSec()));
    }
}
