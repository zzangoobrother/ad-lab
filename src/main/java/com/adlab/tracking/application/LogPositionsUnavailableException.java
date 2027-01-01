package com.adlab.tracking.application;

/** 로그의 위치를 읽지 못했다. 다시 시도할 수 있다. */
public class LogPositionsUnavailableException extends RuntimeException {

    public LogPositionsUnavailableException(String message) {
        super(message);
    }

    public LogPositionsUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
