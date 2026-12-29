package com.adlab.billing;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** 추가 전용 원장. */
@Repository
public class LedgerRepository {

    /** 이미 있는 CHARGE와 새로 넣으려던 값을 비교할 때 쓰는 값. */
    public record Charge(long amountMilliKrw, String currency, String billingPolicy) {
    }

    /** 여러 건을 한 번에 넣을 때의 CHARGE 한 건. */
    public record NewCharge(String impressionId, long amountMilliKrw, LocalDate businessDate, String billingPolicy) {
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

    /**
     * {@link #insertCharge}의 여러 건 처리. 입력에는 같은 노출이 두 번 없어야 하고, 노출 순으로 넣는다.
     *
     * @return 이번에 CHARGE를 넣은 노출
     */
    public Set<String> insertCharges(Collection<NewCharge> charges, Instant createdAt) {
        return jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at)
                        SELECT c.impression_id, 'CHARGE', c.amount, 'KRW', c.business_date, c.billing_policy,
                               :createdAt
                        FROM unnest(CAST(:impressionIds AS text[]), CAST(:amounts AS bigint[]),
                                    CAST(:businessDates AS date[]), CAST(:billingPolicies AS text[]))
                            AS c (impression_id, amount, business_date, billing_policy)
                        ORDER BY c.impression_id
                        ON CONFLICT (impression_id) WHERE entry_type = 'CHARGE' DO NOTHING
                        RETURNING impression_id
                        """)
                .param("impressionIds", charges.stream().map(NewCharge::impressionId).toArray(String[]::new))
                .param("amounts", charges.stream().mapToLong(NewCharge::amountMilliKrw).toArray())
                .param("businessDates",
                        charges.stream().map(c -> c.businessDate().toString()).toArray(String[]::new))
                .param("billingPolicies", charges.stream().map(NewCharge::billingPolicy).toArray(String[]::new))
                .param("createdAt", createdAt.truncatedTo(ChronoUnit.MICROS).atOffset(ZoneOffset.UTC))
                .query(String.class)
                .set();
    }

    /** {@link #findCharge}의 여러 건 처리. */
    public Map<String, Charge> findCharges(Collection<String> impressionIds) {
        return jdbc.sql("""
                        SELECT impression_id, amount_milli_krw, currency, billing_policy FROM ledger
                        WHERE impression_id = ANY(CAST(:impressionIds AS text[])) AND entry_type = 'CHARGE'
                        """)
                .param("impressionIds", impressionIds.toArray(String[]::new))
                .query((rs, row) -> Map.entry(rs.getString("impression_id"), new Charge(
                        rs.getLong("amount_milli_krw"),
                        rs.getString("currency"),
                        rs.getString("billing_policy"))))
                .list()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
