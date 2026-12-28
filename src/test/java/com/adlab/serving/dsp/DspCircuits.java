package com.adlab.serving.dsp;

/** 다른 패키지의 통합 테스트가 서킷 상태를 초기화할 때 쓴다. */
public final class DspCircuits {

    private DspCircuits() {
    }

    public static void reset(DspClient client) {
        client.circuitBreaker().reset();
    }
}
