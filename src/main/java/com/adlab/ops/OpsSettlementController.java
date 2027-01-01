package com.adlab.ops;

import com.adlab.settlement.DailySettlement;
import com.adlab.settlement.DailyView;
import com.adlab.settlement.Review;
import com.adlab.settlement.ReviewDetails;
import com.adlab.settlement.SettlementHeldException;
import com.adlab.settlement.Statement;
import com.adlab.shared.ApiException;
import com.adlab.shared.ApiExceptionHandler;
import com.adlab.shared.ConditionalOnRole;
import com.adlab.shared.LimitedBody;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 일별 정산의 조회와 마감. 원장을 확정하므로 worker 역할에서만 연다. */
@RestController
@ConditionalOnRole("worker")
public class OpsSettlementController {

    private static final Logger log = LoggerFactory.getLogger(OpsSettlementController.class);

    // 이벤트가 가질 수 있는 시각의 Asia/Seoul 날짜 범위. 벗어난 값은 날짜 계산이 넘칠 수도 있다
    private static final LocalDate FIRST_DATE = LocalDate.of(2000, 1, 1);
    private static final LocalDate LAST_DATE = LocalDate.of(2100, 1, 1);
    private static final String FINALIZED = "FINALIZED";
    private static final String CURRENCY = "KRW";

    private final OpsAuthenticator authenticator;
    private final DailySettlement settlement;

    OpsSettlementController(OpsAuthenticator authenticator, DailySettlement settlement) {
        this.authenticator = authenticator;
        this.settlement = settlement;
    }

    record ReviewRequest(String reviewToken, String reviewNote) {
    }

    record FinalizedResponse(
            LocalDate businessDate,
            String status,
            String currency,
            Statement.Amount charges,
            Statement.Amount lateCharges,
            Statement.Amount adjustments,
            long totalMilliKrw,
            long totalKrw,
            long roundingMilliKrw,
            Statement.Unresolved unresolved,
            long lostMessages,
            List<String> replacedSourceLogs,
            String reviewNote,
            Instant finalizedAt) {

        static FinalizedResponse of(Statement statement) {
            return new FinalizedResponse(statement.businessDate(), FINALIZED, CURRENCY, statement.charges(),
                    statement.lateCharges(), statement.adjustments(), statement.totalMilliKrw(),
                    statement.totalKrw(), statement.roundingMilliKrw(), statement.unresolved(),
                    statement.lostMessages(), statement.replacedSourceLogs(), statement.reviewNote(),
                    statement.finalizedAt());
        }
    }

    record ProvisionalResponse(
            LocalDate businessDate,
            String status,
            String currency,
            Statement.Amount charges,
            Statement.Amount adjustments,
            long totalMilliKrw,
            long totalKrw,
            long roundingMilliKrw,
            Statement.Unresolved unresolved,
            Statement.Amount unsettledEarlier,
            List<ReviewDetails.IssueCount> issues) {

        static ProvisionalResponse of(DailyView.Provisional view) {
            return new ProvisionalResponse(view.businessDate(), "PROVISIONAL", CURRENCY, view.charges(),
                    view.adjustments(), view.totalMilliKrw(), view.totalKrw(), view.roundingMilliKrw(),
                    view.unresolved(), view.unsettledEarlier(), view.issues());
        }
    }

    /** 공통 오류의 네 필드에 {@code details}를 더한 본문. */
    record HeldResponse(String code, String message, String requestId, boolean retryable, Object details) {
    }

    // @ModelAttribute 메서드는 매개변수를 해석하기 전에 실행되므로 401이 400보다 먼저다
    @ModelAttribute
    void authenticate(@RequestHeader(value = OpsAuthenticator.HEADER, required = false) String token,
            HttpServletRequest request) {
        authenticator.authenticate(token, request);
    }

    @GetMapping(value = "/v1/billing/daily", produces = MediaType.APPLICATION_JSON_VALUE)
    Object daily(@RequestParam String date) {
        return switch (settlement.view(parseDate(date))) {
            case DailyView.Finalized finalized -> FinalizedResponse.of(finalized.statement());
            case DailyView.Provisional provisional -> ProvisionalResponse.of(provisional);
        };
    }

    // 응답 형식을 정해 두지 않으면 마감을 커밋한 뒤에 406이 나갈 수 있다. 로그에는 사유와 토큰을 남기지 않는다
    @PostMapping(value = "/v1/billing/daily/{date}/finalize", produces = MediaType.APPLICATION_JSON_VALUE)
    FinalizedResponse finalizeDay(@PathVariable String date,
            @RequestBody(required = false) @LimitedBody ReviewRequest body) {
        LocalDate businessDate = parseDate(date);
        try {
            Statement statement = settlement.finalizeDay(businessDate, review(body));
            log.info("정산 확정 date={} result={} totalMilliKrw={}", businessDate, FINALIZED,
                    statement.totalMilliKrw());
            return FinalizedResponse.of(statement);
        } catch (SettlementHeldException e) {
            log.info("정산 보류 date={} result={}", businessDate, e.code());
            throw e;
        } catch (LogPositionsUnavailableException e) {
            log.warn("정산 보류 date={} result=SETTLEMENT_UNAVAILABLE", businessDate, e);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "SETTLEMENT_UNAVAILABLE",
                    "잠시 후 다시 시도하세요", true, e);
        }
    }

    @ExceptionHandler(SettlementHeldException.class)
    ResponseEntity<HeldResponse> held(SettlementHeldException ex, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new HeldResponse(ex.code().name(), ex.getMessage(),
                (String) request.getAttribute(ApiExceptionHandler.REQUEST_ID), ex.retryable(), ex.details()));
    }

    // 둘 다 없으면 확인 없는 요청이다. 하나만 있으면 Review가 거절한다
    private static Review review(ReviewRequest body) {
        if (body == null || body.reviewToken() == null && body.reviewNote() == null) {
            return null;
        }
        try {
            return new Review(body.reviewToken(), body.reviewNote());
        } catch (IllegalArgumentException e) {
            throw invalidRequest(e.getMessage());
        }
    }

    private static LocalDate parseDate(String value) {
        LocalDate date;
        try {
            date = LocalDate.parse(value);
        } catch (DateTimeParseException e) {
            throw invalidRequest("date는 yyyy-MM-dd 형식입니다");
        }
        if (date.isBefore(FIRST_DATE) || date.isAfter(LAST_DATE)) {
            throw invalidRequest("date는 " + FIRST_DATE + "부터 " + LAST_DATE + "까지입니다");
        }
        return date;
    }

    private static ApiException invalidRequest(String message) {
        return new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", message, false);
    }
}
