package com.adlab.tracking.application;

/** 처리 한도를 넘어 받지 않았다. 저장한 것은 없다. */
public class IntakeOverloadedException extends RuntimeException {

    public IntakeOverloadedException(String message) {
        super(message);
    }
}
