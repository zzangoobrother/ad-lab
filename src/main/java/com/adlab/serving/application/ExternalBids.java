package com.adlab.serving.application;

import java.util.List;

/** 입찰 결과. 광고는 앞에서부터 자리에 넣는다. */
public record ExternalBids(List<ExternalAd> ads, ExternalResult result) {

    public ExternalBids {
        ads = List.copyOf(ads);
    }
}
