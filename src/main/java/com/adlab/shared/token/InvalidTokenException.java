package com.adlab.shared.token;

/** 형식이 틀렸거나 서명이 맞지 않는 추적 토큰. */
public class InvalidTokenException extends RuntimeException {

    InvalidTokenException() {
        super("추적 토큰이 올바르지 않습니다");
    }
}
