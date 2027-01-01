package com.adlab.billing;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;

/** 업무일({@code Asia/Seoul} 날짜)과 마감 가능 시각. */
public final class BusinessCalendar {

    private static final ZoneId ZONE = ZoneId.of("Asia/Seoul");

    private BusinessCalendar() {
    }

    public static LocalDate dateOf(Instant occurredAt) {
        return occurredAt.atZone(ZONE).toLocalDate();
    }

    /** 늦게 오는 이벤트를 기다리려고 이틀 뒤 00:00부터 마감한다. */
    public static Instant closableAt(LocalDate businessDate) {
        return businessDate.plusDays(2).atStartOfDay(ZONE).toInstant();
    }
}
