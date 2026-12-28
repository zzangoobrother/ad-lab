package com.adlab.tracking.kafka;

/** 메시지를 이벤트로 해석할 수 없다. 메시지는 고정된 사유이며 받은 값을 담지 않는다. */
public class InvalidMessageException extends RuntimeException {

    public InvalidMessageException(String reason) {
        super(reason);
    }
}
