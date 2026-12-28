package com.adlab.serving.application;

/** 외부 입찰 호출의 결과 분류. */
public enum ExternalResult {
    NOT_CALLED, BID, NO_BID, TIMEOUT, ERROR, INVALID, REJECTED
}
