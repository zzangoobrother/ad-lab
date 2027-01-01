package com.adlab.billing;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BusinessCalendarTest {

    @Test
    @DisplayName("업무일은 Asia/Seoul 날짜이고 자정에 바뀐다")
    void datesBySeoulMidnight() {
        assertThat(BusinessCalendar.dateOf(Instant.parse("2027-01-05T14:59:59.999999Z")))
                .isEqualTo(LocalDate.of(2027, 1, 5));
        assertThat(BusinessCalendar.dateOf(Instant.parse("2027-01-05T15:00:00Z")))
                .isEqualTo(LocalDate.of(2027, 1, 6));
    }

    @Test
    @DisplayName("업무일은 이틀 뒤 00:00(Asia/Seoul)부터 마감할 수 있다")
    void closableTwoDaysLater() {
        assertThat(BusinessCalendar.closableAt(LocalDate.of(2027, 1, 5)))
                .isEqualTo(Instant.parse("2027-01-06T15:00:00Z"));
    }
}
