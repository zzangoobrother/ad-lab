package com.adlab.shared;

/** 모든 오류 응답의 본문. */
public record ApiError(String code, String message, String requestId, boolean retryable) {
}
