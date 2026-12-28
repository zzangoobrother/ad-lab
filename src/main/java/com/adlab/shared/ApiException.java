package com.adlab.shared;

import org.springframework.http.HttpStatus;

/** HTTP 상태와 오류 코드를 정해 던지는 예외. 메시지는 응답에 그대로 나가므로 내부 정보를 담지 않는다. */
public class ApiException extends RuntimeException {

    private final HttpStatus status;
    private final String code;
    private final boolean retryable;

    public ApiException(HttpStatus status, String code, String message, boolean retryable) {
        this(status, code, message, retryable, null);
    }

    public ApiException(HttpStatus status, String code, String message, boolean retryable, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.code = code;
        this.retryable = retryable;
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }

    public boolean retryable() {
        return retryable;
    }
}
