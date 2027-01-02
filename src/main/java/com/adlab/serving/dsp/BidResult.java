package com.adlab.serving.dsp;

import com.adlab.serving.application.ExternalAd;
import java.util.List;

/** DSP 호출 한 번의 결과 분류. */
public sealed interface BidResult {

    /** 검증을 통과해 고른 광고. 비어 있지 않다. */
    record Bid(List<ExternalAd> ads) implements BidResult {
    }

    record NoBid() implements BidResult {
    }

    record Timeout() implements BidResult {
    }

    record Failed(String reason) implements BidResult {
    }

    record Invalid(String reason) implements BidResult {
    }

    /** 우리 쪽에서 호출하지 않았다. reason은 bulkhead, circuit_open, no_time 중 하나. */
    record Rejected(String reason) implements BidResult {
    }
}
