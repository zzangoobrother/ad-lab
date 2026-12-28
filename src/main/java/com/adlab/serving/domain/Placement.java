package com.adlab.serving.domain;

import java.util.Set;

/** 광고 지면. 빈 기기 목록은 모든 기기를 허용한다. */
public record Placement(
        String placementId,
        ContentType contentType,
        Set<String> deviceTypes,
        int maxAds,
        int maxDurationSec,
        Fallback fallback) {

    public enum ContentType {
        LIVE, VOD
    }

    public enum Fallback {
        SLATE, SKIP
    }

    public Placement {
        deviceTypes = Set.copyOf(deviceTypes);
    }

    public boolean allowsDevice(String deviceType) {
        return deviceTypes.isEmpty() || deviceTypes.contains(deviceType);
    }
}
