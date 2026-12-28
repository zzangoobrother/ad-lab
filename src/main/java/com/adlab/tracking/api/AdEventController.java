package com.adlab.tracking.api;

import com.adlab.shared.ApiException;
import com.adlab.shared.ApiExceptionHandler;
import com.adlab.shared.ClientAuthenticator;
import com.adlab.shared.ConditionalOnRole;
import com.adlab.shared.LimitedBody;
import com.adlab.shared.token.InvalidTokenException;
import com.adlab.shared.token.TrackingToken;
import com.adlab.shared.token.TrackingTokenCodec;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.IntakeOverloadedException;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** 재생 이벤트를 받는다. 저장이 확실할 때만 202를 주며, 과금 여부는 응답이 보장하지 않는다. */
@RestController
@ConditionalOnRole("collector")
public class AdEventController {

    private static final String CLIENT_ID = "adlab.clientId";

    private final EventIntake intake;
    private final ClientAuthenticator authenticator;
    private final TrackingTokenCodec tokens;
    private final Clock clock;

    AdEventController(EventIntake intake, ClientAuthenticator authenticator, TrackingTokenCodec tokens, Clock clock) {
        this.intake = intake;
        this.authenticator = authenticator;
        this.tokens = tokens;
        this.clock = clock;
    }

    // @ModelAttribute 메서드는 본문을 읽기 전에 실행된다
    @ModelAttribute
    void authenticate(@RequestHeader(value = ClientAuthenticator.HEADER, required = false) String token,
            HttpServletRequest request) {
        request.setAttribute(ApiExceptionHandler.REQUEST_ID, ApiExceptionHandler.newRequestId());
        request.setAttribute(CLIENT_ID, authenticator.authenticate(token));
    }

    @PostMapping("/v1/ad-events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Accepted accept(@Valid @RequestBody @LimitedBody AdEventRequest body, HttpServletRequest request) {
        Instant receivedAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
        String clientId = (String) request.getAttribute(CLIENT_ID);
        if (!clientId.equalsIgnoreCase(body.source())) {
            throw new ApiException(HttpStatus.FORBIDDEN, "SOURCE_MISMATCH",
                    "source가 인증된 발행자와 다릅니다", false);
        }
        verifyToken(body, receivedAt);
        AcceptedEvent event = toEvent(body, clientId, receivedAt);
        try {
            intake.accept(event);
        } catch (IntakeUnavailableException e) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "INTAKE_UNAVAILABLE",
                    "이벤트 저장을 확인하지 못했습니다. 같은 eventId로 다시 보내세요", true, e);
        } catch (IntakeOverloadedException e) {
            throw new ApiException(HttpStatus.TOO_MANY_REQUESTS, "INTAKE_OVERLOADED",
                    "요청이 많아 받지 않았습니다. 잠시 후 다시 보내세요", true, e);
        }
        return new Accepted(event.eventId(), "ACCEPTED");
    }

    // 어느 확인에서 걸렸는지는 알리지 않는다
    private void verifyToken(AdEventRequest body, Instant receivedAt) {
        try {
            TrackingToken token = tokens.verify(body.trackingToken());
            if (receivedAt.isBefore(token.receiveUntil()) && token.impressionId().equals(body.impressionId())) {
                return;
            }
        } catch (InvalidTokenException e) {
            // 아래에서 같은 응답으로 거절한다
        }
        throw new ApiException(HttpStatus.FORBIDDEN, "INVALID_TOKEN", "추적 토큰이 유효하지 않습니다", false);
    }

    private static AcceptedEvent toEvent(AdEventRequest body, String publisherId, Instant receivedAt) {
        try {
            return new AcceptedEvent(body.schemaVersion(), publisherId, body.eventId(), body.impressionId(),
                    body.type(), OffsetDateTime.parse(body.occurredAt()).toInstant(), receivedAt);
        } catch (DateTimeParseException | IllegalArgumentException e) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "요청 형식이 올바르지 않습니다", false);
        }
    }

    record Accepted(String eventId, String status) {
    }
}
