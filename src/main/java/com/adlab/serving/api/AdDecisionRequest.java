package com.adlab.serving.api;

import com.adlab.serving.application.DecisionCommand;
import com.adlab.serving.domain.Placement;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/** {@code POST /v1/ad-decisions} 본문. */
public record AdDecisionRequest(
        @NotNull @Pattern(regexp = ID) String playbackSessionId,
        @NotNull @Pattern(regexp = ID) String breakId,
        @NotNull @Pattern(regexp = ID) String placementId,
        @NotNull DeviceType deviceType,
        @NotNull Placement.ContentType contentType,
        @NotNull @Pattern(regexp = ID) String viewerKey,
        @NotNull @Min(1) @Max(2) Integer requestedAds,
        @NotNull @Min(1) @Max(60) Integer breakDurationSec) {

    private static final String ID = "[A-Za-z0-9._:-]{1,64}";

    public enum DeviceType {
        CTV, MOBILE, WEB, TABLET
    }

    DecisionCommand toCommand() {
        return new DecisionCommand(playbackSessionId, breakId, placementId, deviceType.name(), contentType,
                viewerKey, requestedAds, breakDurationSec);
    }

    @Override
    public String toString() {
        // viewerKey가 로그에 남지 않게 한다
        return "AdDecisionRequest[playbackSessionId=" + playbackSessionId + ", breakId=" + breakId + "]";
    }
}
