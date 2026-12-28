package com.adlab.tracking.domain;

/** 수신 로그의 위치. 같은 위치를 다시 받으면 재처리로 본다. */
public record ReceiptPosition(String sourceLog, int partition, long offset) {
}
