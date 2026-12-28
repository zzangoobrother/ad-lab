package com.adlab.billing;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 추가 전용 원장. */
@Repository
public class LedgerRepository {

    /** 이미 있는 CHARGE와 새로 넣으려던 값을 비교할 때 쓰는 값. */
    public record Charge(long amountMilliKrw, String currency, String billingPolicy) {
    }

    private final JdbcClient jdbc;

    LedgerRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * 노출의 CHARGE를 넣는다. 이미 CHARGE가 있으면 넣지 않고 {@code false}다.
     * 무시하는 것은 노출당 CHARGE 1건 제약의 충돌뿐이고, 다른 제약 위반은 예외로 올라간다.
     */
    public boolean insertCharge(String impressionId, long amountMilliKrw, LocalDate businessDate,
            String billingPolicy, Instant createdAt) {
        return jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        VALUES (:impressionId, 'CHARGE', :amount, 'KRW', :businessDate, :billingPolicy, :createdAt)
                        ON CONFLICT (impression_id) WHERE entry_type = 'CHARGE' DO NOTHING
                        """)
                .param("impressionId", impressionId)
                .param("amount", amountMilliKrw)
                .param("businessDate", businessDate)
                .param("billingPolicy", billingPolicy)
                .param("createdAt", createdAt.truncatedTo(ChronoUnit.MICROS).atOffset(ZoneOffset.UTC))
                .update() == 1;
    }

    /** 노출의 CHARGE. {@link #insertCharge}가 {@code false}를 돌려준 뒤에 부른다. 원장은 지우지 않으므로 반드시 있다. */
    public Charge findCharge(String impressionId) {
        return jdbc.sql("""
                        SELECT amount_milli_krw, currency, billing_policy FROM ledger
                        WHERE impression_id = :impressionId AND entry_type = 'CHARGE'
                        """)
                .param("impressionId", impressionId)
                .query((rs, row) -> new Charge(
                        rs.getLong("amount_milli_krw"),
                        rs.getString("currency"),
                        rs.getString("billing_policy")))
                .single();
    }
}
