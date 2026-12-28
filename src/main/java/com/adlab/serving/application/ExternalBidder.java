package com.adlab.serving.application;

import java.time.Duration;
import java.util.List;

/** 직접 광고로 못 채운 자리를 외부에서 받아 온다. 트랜잭션 밖에서 호출한다. */
public interface ExternalBidder {

    /** 구현 빈이 없을 때 쓰는 기본값. 아무것도 부르지 않는다. */
    ExternalBidder NONE = (context, budget) -> new ExternalBids(List.of(), ExternalResult.NOT_CALLED);

    /**
     * @param budget 결정 요청의 남은 예산. 구현은 이 안에서 저장할 시간을 남기고 끝내야 한다
     */
    ExternalBids bid(BidContext context, Duration budget);
}
