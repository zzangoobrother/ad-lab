package com.adlab.ops;

import com.adlab.shared.ApiException;
import com.adlab.shared.ConditionalOnRole;
import com.adlab.tracking.application.PendingReplayer;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 원장에 쓰는 작업이므로 worker 역할에서만 연다. */
@RestController
@ConditionalOnRole("worker")
public class OpsReplayController {

    private static final int MAX_LIMIT = 1_000;

    private final OpsAuthenticator authenticator;
    private final PendingReplayer replayer;

    OpsReplayController(OpsAuthenticator authenticator, PendingReplayer replayer) {
        this.authenticator = authenticator;
        this.replayer = replayer;
    }

    record Replayed(int replayed) {
    }

    @ModelAttribute
    void authenticate(@RequestHeader(value = OpsAuthenticator.HEADER, required = false) String token,
            HttpServletRequest request) {
        authenticator.authenticate(token, request);
    }

    @PostMapping("/v1/ops/events/replay")
    Replayed replay(@RequestParam(defaultValue = "100") int limit) {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "limit은 1~1,000입니다", false);
        }
        return new Replayed(replayer.replay(limit));
    }
}
