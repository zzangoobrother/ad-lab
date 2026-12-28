package com.adlab.tracking.domain;

/** 수신 한 건의 처리 결과. REPLAYED는 이미 처리한 위치라는 뜻이며 저장하지 않는다. */
public enum Disposition {
    REPLAYED,
    DUPLICATE,
    QUARANTINED,
    PENDING_MATCH,
    METRIC_ONLY,
    CHARGED,
    BUSINESS_DUPLICATE
}
