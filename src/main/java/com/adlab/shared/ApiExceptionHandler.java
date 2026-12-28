package com.adlab.shared;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * 모든 오류를 {@link ApiError} 본문으로 바꾼다.
 * 요청 값(토큰, viewerKey)이 섞일 수 있는 프레임워크 예외의 메시지는 응답과 로그에 남기지 않는다.
 */
@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    /** 컨트롤러가 요청 ID를 담아 두는 요청 속성 이름. */
    public static final String REQUEST_ID = "adlab.requestId";

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    public static String newRequestId() {
        return "req-" + UUID.randomUUID();
    }

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Object> handleApi(ApiException ex, WebRequest request) {
        if (ex.status().is5xxServerError()) {
            log.warn("요청 처리 실패 code={} cause={}", ex.code(), causeName(ex));
        }
        return error(ex.status(), ex.code(), ex.getMessage(), ex.retryable(), request);
    }

    @ExceptionHandler({DataAccessException.class, TransactionException.class})
    ResponseEntity<Object> handleStorage(RuntimeException ex, WebRequest request) {
        log.warn("저장소 오류 cause={}", ex.getClass().getName());
        return error(HttpStatus.SERVICE_UNAVAILABLE, "STORAGE_UNAVAILABLE", "잠시 후 다시 시도하세요", true, request);
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Object> handleUnexpected(Exception ex, WebRequest request) {
        log.error("처리하지 못한 오류", ex);
        return error(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "서버 오류입니다", false, request);
    }

    // Spring MVC 표준 예외(깨진 JSON, 검증 실패, 지원하지 않는 메서드 등)
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body, HttpHeaders headers,
            HttpStatusCode statusCode, WebRequest request) {
        boolean clientError = statusCode.is4xxClientError();
        return ResponseEntity.status(statusCode)
                .headers(headers)
                .body(new ApiError(
                        clientError ? "INVALID_REQUEST" : "INTERNAL_ERROR",
                        clientError ? "요청 형식이 올바르지 않습니다" : "서버 오류입니다",
                        requestId(request),
                        false));
    }

    private static ResponseEntity<Object> error(HttpStatus status, String code, String message, boolean retryable,
            WebRequest request) {
        return ResponseEntity.status(status).body(new ApiError(code, message, requestId(request), retryable));
    }

    private static String requestId(WebRequest request) {
        Object requestId = request.getAttribute(REQUEST_ID, RequestAttributes.SCOPE_REQUEST);
        return requestId != null ? requestId.toString() : newRequestId();
    }

    private static String causeName(Throwable ex) {
        return ex.getCause() == null ? "-" : ex.getCause().getClass().getName();
    }
}
