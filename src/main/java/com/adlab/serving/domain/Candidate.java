package com.adlab.serving.domain;

/** 조회 시점의 조건을 담은 직접 광고 후보. */
public record Candidate(
        String campaignId,
        long campaignVersion,
        String creativeId,
        int priority,
        long cpmKrw,
        int durationSec,
        String mediaRef) {
}
