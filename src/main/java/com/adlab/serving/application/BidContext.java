package com.adlab.serving.application;

/** 입찰 요청에 필요한 정보. {@code slots}와 {@code remainingSec}은 직접 광고를 뺀 남은 자리와 시간이다. */
public record BidContext(String requestId, String placementId, String deviceType, int slots, int remainingSec) {
}
