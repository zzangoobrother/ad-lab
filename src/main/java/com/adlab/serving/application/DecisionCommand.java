package com.adlab.serving.application;

import com.adlab.serving.domain.Placement;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** 검증을 마친 결정 요청. {@code viewerKey}는 fingerprint에만 쓰고 저장하지 않는다. */
public record DecisionCommand(
        String sessionId,
        String breakId,
        String placementId,
        String deviceType,
        Placement.ContentType contentType,
        String viewerKey,
        int requestedAds,
        int breakDurationSec) {

    /** 같은 키의 재시도가 같은 요청인지 가리는 값. */
    String fingerprint() {
        // ID에는 '|'가 올 수 없으므로 구분자로 쓴다
        String normalized = String.join("|", placementId, deviceType, contentType.name(), viewerKey,
                Integer.toString(requestedAds), Integer.toString(breakDurationSec));
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(normalized.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public String toString() {
        return "DecisionCommand[sessionId=" + sessionId + ", breakId=" + breakId + "]";
    }
}
