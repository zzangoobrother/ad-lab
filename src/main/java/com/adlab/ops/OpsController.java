package com.adlab.ops;

import com.adlab.ops.OpsQueries.DecisionView;
import com.adlab.ops.OpsQueries.EventRow;
import com.adlab.ops.OpsQueries.LedgerEntry;
import com.adlab.shared.ApiException;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 운영 조회 API. 모든 역할에서 열린다. */
@RestController
public class OpsController {

    private static final Pattern EXTERNAL_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");

    private final OpsAuthenticator authenticator;
    private final OpsQueries queries;

    OpsController(OpsAuthenticator authenticator, OpsQueries queries) {
        this.authenticator = authenticator;
        this.queries = queries;
    }

    record EventStatus(String eventId, String status, String billingOutcome, String impressionId, String reason) {
    }

    // @ModelAttribute 메서드는 매개변수를 해석하기 전에 실행되므로 401이 400보다 먼저다
    @ModelAttribute
    void authenticate(@RequestHeader(value = OpsAuthenticator.HEADER, required = false) String token,
            HttpServletRequest request) {
        authenticator.authenticate(token, request);
    }

    @GetMapping("/v1/ad-events/{source}/{eventId}")
    EventStatus event(@PathVariable String source, @PathVariable String eventId) {
        EventRow event = queries.findEvent(requireId(source), requireId(eventId))
                .orElseThrow(OpsController::notFound);
        return switch (event.state()) {
            case "CHARGED" -> status(event, "PROCESSED", "CHARGED");
            case "METRIC_ONLY" -> status(event, "PROCESSED", "NOT_CHARGED");
            case "BUSINESS_DUPLICATE" -> status(event, "PROCESSED", "DUPLICATE");
            case "PENDING_MATCH" -> status(event, "PENDING_MATCH", "PENDING");
            case "QUARANTINED" -> status(event, "QUARANTINED", "REJECTED");
            default -> throw new IllegalStateException("알 수 없는 이벤트 상태입니다: " + event.state());
        };
    }

    @GetMapping("/v1/decisions/{decisionId}")
    DecisionView decision(@PathVariable String decisionId) {
        return queries.findDecision(requireId(decisionId)).orElseThrow(OpsController::notFound);
    }

    @GetMapping("/v1/billing/ledger")
    List<LedgerEntry> ledger(@RequestParam String impressionId) {
        return queries.findLedger(requireId(impressionId));
    }

    private static EventStatus status(EventRow event, String status, String billingOutcome) {
        return new EventStatus(event.eventId(), status, billingOutcome, event.impressionId(), event.reason());
    }

    private static String requireId(String value) {
        if (!EXTERNAL_ID.matcher(value).matches()) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "ID 형식이 올바르지 않습니다", false);
        }
        return value;
    }

    private static ApiException notFound() {
        return new ApiException(HttpStatus.NOT_FOUND, "NOT_FOUND", "대상을 찾을 수 없습니다", false);
    }
}
