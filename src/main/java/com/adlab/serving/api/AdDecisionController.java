package com.adlab.serving.api;

import com.adlab.serving.application.AdDecisionService;
import com.adlab.serving.domain.Decision;
import com.adlab.shared.ApiExceptionHandler;
import com.adlab.shared.ClientAuthenticator;
import com.adlab.shared.ConditionalOnRole;
import com.adlab.shared.LimitedBody;
import com.adlab.shared.token.TrackingToken;
import com.adlab.shared.token.TrackingTokenCodec;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
@ConditionalOnRole("serving")
public class AdDecisionController {

    private final AdDecisionService service;
    private final ClientAuthenticator authenticator;
    private final TrackingTokenCodec tokens;

    AdDecisionController(AdDecisionService service, ClientAuthenticator authenticator, TrackingTokenCodec tokens) {
        this.service = service;
        this.authenticator = authenticator;
        this.tokens = tokens;
    }

    // @ModelAttribute 메서드는 본문을 읽기 전에 실행되므로 인증 실패가 본문 오류보다 먼저 401이 된다
    @ModelAttribute
    void authenticate(@RequestHeader(value = ClientAuthenticator.HEADER, required = false) String token,
            HttpServletRequest request) {
        request.setAttribute(ApiExceptionHandler.REQUEST_ID, ApiExceptionHandler.newRequestId());
        authenticator.authenticate(token);
    }

    @PostMapping("/v1/ad-decisions")
    AdDecisionResponse decide(@Valid @RequestBody @LimitedBody AdDecisionRequest body, HttpServletRequest request) {
        String requestId = (String) request.getAttribute(ApiExceptionHandler.REQUEST_ID);
        return service.decide(body.toCommand(), requestId, this::toResponse);
    }

    // 첫 응답과 재시도 응답이 같도록 저장한 값과 저장한 서명 키로만 만든다
    private AdDecisionResponse toResponse(Decision decision) {
        return new AdDecisionResponse(
                decision.decisionId(),
                decision.outcome(),
                decision.reason(),
                decision.playUntil(),
                decision.ads().stream()
                        .map(ad -> new AdDecisionResponse.Ad(ad.slotIndex(), ad.impressionId(), ad.source(),
                                ad.durationSec(), ad.mediaRef(),
                                tokens.sign(new TrackingToken(ad.impressionId(), decision.sessionId(),
                                        decision.decidedAt(), decision.playUntil(), decision.receiveUntil()),
                                        decision.signingKeyId())))
                        .toList(),
                decision.remainingSec(),
                decision.fallback());
    }
}
