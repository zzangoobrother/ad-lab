package com.adlab.serving.dsp;

import com.adlab.serving.application.BidContext;
import com.adlab.serving.application.ExternalBidder;
import com.adlab.serving.application.ExternalBids;
import com.adlab.serving.application.ExternalResult;
import com.adlab.serving.dsp.OpenRtbMessages.BidRequest;
import com.adlab.serving.dsp.OpenRtbMessages.Imp;
import com.adlab.serving.dsp.OpenRtbMessages.Video;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Component;

/** 직접 광고로 채우지 못한 자리를 DSP에 묻는다. */
@Component
@EnableConfigurationProperties(DspProperties.class)
public class DspBidder implements ExternalBidder {

    private final DspClient client;
    private final DspProperties properties;

    public DspBidder(DspClient client, DspProperties properties) {
        this.client = client;
        this.properties = properties;
    }

    /** budget은 광고 결정 전체의 남은 예산이다. 저장과 응답 몫을 뺀 만큼만 DSP에 쓴다. */
    @Override
    public ExternalBids bid(BidContext context, Duration budget) {
        // 요청을 준비하는 시간도 DSP 예산에 넣는다
        long entered = client.nanoTime();
        Duration available = budget.minus(properties.reserve());
        Duration dspBudget = available.compareTo(properties.maxBudget()) < 0 ? available : properties.maxBudget();
        if (properties.baseUrl().isBlank() || context.slots() <= 0 || context.remainingSec() <= 0
                || dspBudget.toMillis() <= 0) {
            return none(ExternalResult.NOT_CALLED);
        }
        Video video = new Video(List.of("video/mp4"), 1, context.remainingSec());
        List<Imp> imps = IntStream.rangeClosed(1, context.slots())
                .mapToObj(slot -> new Imp(String.valueOf(slot), video, 0, "KRW"))
                .toList();
        BidRequest request = new BidRequest(context.requestId(), imps, dspBudget.toMillis(), List.of("KRW"));

        return switch (client.bidBy(request, entered + dspBudget.toNanos())) {
            case BidResult.Bid bid -> new ExternalBids(bid.ads(), ExternalResult.BID);
            case BidResult.NoBid noBid -> none(ExternalResult.NO_BID);
            case BidResult.Timeout timeout -> none(ExternalResult.TIMEOUT);
            case BidResult.Failed failed -> none(ExternalResult.ERROR);
            case BidResult.Invalid invalid -> none(ExternalResult.INVALID);
            case BidResult.Rejected rejected -> none(ExternalResult.REJECTED);
        };
    }

    private static ExternalBids none(ExternalResult result) {
        return new ExternalBids(List.of(), result);
    }
}
