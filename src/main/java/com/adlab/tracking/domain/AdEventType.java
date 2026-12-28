package com.adlab.tracking.domain;

/** 광고 재생 이벤트 종류. 과금하는 것은 IMPRESSION뿐이고 나머지는 지표로만 남긴다. */
public enum AdEventType {
    IMPRESSION,
    START,
    FIRST_QUARTILE,
    MIDPOINT,
    THIRD_QUARTILE,
    COMPLETE,
    ERROR,
    SKIP
}
