package com.adlab.tracking.application;

/** 저장을 확인할 수 없다. 보낸 쪽은 같은 이벤트 ID로 다시 보낸다. */
public class IntakeUnavailableException extends RuntimeException {

    public IntakeUnavailableException(String message) {
        super(message);
    }

    public IntakeUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
