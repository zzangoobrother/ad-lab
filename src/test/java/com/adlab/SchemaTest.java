package com.adlab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.support.IntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;

@IntegrationTest
class SchemaTest {

    @Autowired
    JdbcClient jdbc;

    @Test
    @DisplayName("같은 노출의 두 번째 CHARGE는 거절한다")
    void rejectsSecondChargeForImpression() {
        insertLedger("imp-1", "CHARGE", 10_000, null);

        assertThatThrownBy(() -> insertLedger("imp-1", "CHARGE", 10_000, null))
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    @DisplayName("같은 노출의 ADJUSTMENT는 ref가 다르면 여러 건 허용한다")
    void allowsAdjustmentsWithDifferentRefs() {
        insertLedger("imp-1", "CHARGE", 10_000, null);
        insertLedger("imp-1", "ADJUSTMENT", -5_000, "adj-1");
        insertLedger("imp-1", "ADJUSTMENT", -5_000, "adj-2");

        long adjustments = jdbc.sql("SELECT count(*) FROM ledger WHERE entry_type = 'ADJUSTMENT'")
                .query(Long.class)
                .single();
        assertThat(adjustments).isEqualTo(2);
    }

    @Test
    @DisplayName("같은 ref의 ADJUSTMENT는 거절한다")
    void rejectsDuplicateAdjustmentRef() {
        insertLedger("imp-1", "ADJUSTMENT", -5_000, "adj-1");

        assertThatThrownBy(() -> insertLedger("imp-2", "ADJUSTMENT", -5_000, "adj-1"))
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    @DisplayName("ref 없는 ADJUSTMENT와 음수 CHARGE는 거절한다")
    void rejectsInvalidLedgerEntries() {
        assertThatThrownBy(() -> insertLedger("imp-1", "ADJUSTMENT", -5_000, null))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_ledger_adjustment_ref");
        assertThatThrownBy(() -> insertLedger("imp-1", "CHARGE", -1, null))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_ledger_charge_amount");
    }

    @Test
    @DisplayName("같은 (session_id, break_id)의 두 번째 결정은 거절한다")
    void rejectsSecondDecisionForBreak() {
        insertDecision("dec-1", "ses-1", "brk-1");

        assertThatThrownBy(() -> insertDecision("dec-2", "ses-1", "brk-1"))
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    @DisplayName("캠페인 정책과 원장은 수정과 삭제를 거절한다")
    void rejectsMutationOfPolicyAndLedger() {
        jdbc.sql("INSERT INTO campaign VALUES ('cmp-1', 'ACTIVE', now(), now() + interval '1 day', 1, 1)").update();
        jdbc.sql("INSERT INTO campaign_policy VALUES ('cmp-1', 1, 100, '{}', '{}')").update();
        insertLedger("imp-1", "CHARGE", 10_000, null);

        assertRejected("UPDATE campaign_policy SET cpm_krw = 200");
        assertRejected("DELETE FROM campaign_policy");
        assertRejected("UPDATE ledger SET amount_milli_krw = 1");
        assertRejected("DELETE FROM ledger");
    }

    @Test
    @DisplayName("결정과 스냅샷은 수정을 거절하고 보존 기간이 지난 삭제는 허용한다")
    void rejectsUpdateOfDecisionButAllowsDelete() {
        insertDecision("dec-1", "ses-1", "brk-1");
        jdbc.sql("""
                        INSERT INTO served_ad VALUES ('imp-1', 'dec-1', 0, 'DIRECT', 'cmp-1', 'cr-1', 100, 'KRW',
                                                      'CPM_V1', 'm', 30)
                        """)
                .update();

        assertRejected("UPDATE ad_decision SET outcome = 'FILLED'");
        assertRejected("UPDATE served_ad SET cpm_krw = 200");
        assertThat(jdbc.sql("DELETE FROM served_ad").update()).isOne();
        assertThat(jdbc.sql("DELETE FROM ad_decision").update()).isOne();
    }

    @Test
    @DisplayName("정산의 네 표는 수정과 삭제를 거절한다")
    void rejectsMutationOfSettlementTables() {
        insertStatement("2027-01-01", 30_000, 0, 0, 30_000, 30, 0);
        jdbc.sql("INSERT INTO billing_statement_entry VALUES (1, DATE '2027-01-01')").update();
        jdbc.sql("INSERT INTO billing_statement_cutoff VALUES (DATE '2027-01-01', 't@1', 0, 3, 0)").update();
        jdbc.sql("""
                        INSERT INTO billing_statement_issue (source_log, partition_no, log_offset, state,
                                                             statement_date, reason, impact, estimated_milli_krw)
                        VALUES ('t@1', 0, 0, 'QUARANTINED', DATE '2027-01-01', NULL, 'NONE', NULL)
                        """)
                .update();

        assertRejected("UPDATE billing_statement SET review_note = 'x'");
        assertRejected("DELETE FROM billing_statement");
        assertRejected("UPDATE billing_statement_entry SET statement_date = DATE '2027-01-02'");
        assertRejected("DELETE FROM billing_statement_entry");
        assertRejected("UPDATE billing_statement_cutoff SET next_offset = 4");
        assertRejected("DELETE FROM billing_statement_cutoff");
        assertRejected("UPDATE billing_statement_issue SET reason = 'x'");
        assertRejected("DELETE FROM billing_statement_issue");
    }

    @Test
    @DisplayName("원장 한 행은 두 번 배정할 수 없다")
    void rejectsSecondAssignmentOfEntry() {
        jdbc.sql("INSERT INTO billing_statement_entry VALUES (1, DATE '2027-01-01')").update();

        assertThatThrownBy(() -> jdbc.sql("INSERT INTO billing_statement_entry VALUES (1, DATE '2027-01-02')")
                .update())
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    @DisplayName("합계나 반올림 차이가 맞지 않는 정산은 거절한다")
    void rejectsInconsistentStatement() {
        assertThatThrownBy(() -> insertStatement("2027-01-01", 10_000, 2_000, -1_000, 12_000, 12, 0))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_billing_statement_total");
        assertThatThrownBy(() -> insertStatement("2027-01-01", 11_400, 0, 0, 11_400, 11, 0))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_billing_statement_rounding");
        assertThatThrownBy(() -> insertStatement("2027-01-01", 11_501, 0, 0, 11_501, 11, 501))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_billing_statement_rounding_range");
        assertThatThrownBy(() -> insertStatement("2027-01-01", 11_499, 0, 0, 11_499, 12, -501))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("ck_billing_statement_rounding_range");
    }

    private void insertStatement(String date, long charge, long late, long adjustment, long total, long totalKrw,
            long rounding) {
        jdbc.sql("""
                        INSERT INTO billing_statement (business_date, source_log, replaced_source_logs,
                            charge_count, charge_milli_krw, late_count, late_milli_krw,
                            adjustment_count, adjustment_milli_krw, total_milli_krw, total_krw, rounding_milli_krw,
                            unresolved_count, unresolved_estimated_milli_krw, unresolved_unknown_count,
                            review_note, finalized_at)
                        VALUES (CAST(:date AS date), 't@1', '{}', 1, :charge, 1, :late, 1, :adjustment,
                                :total, :totalKrw, :rounding, 0, 0, 0, NULL, now())
                        """)
                .param("date", date)
                .param("charge", charge)
                .param("late", late)
                .param("adjustment", adjustment)
                .param("total", total)
                .param("totalKrw", totalKrw)
                .param("rounding", rounding)
                .update();
    }

    private void assertRejected(String sql) {
        assertThatThrownBy(() -> jdbc.sql(sql).update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("허용하지 않는다");
    }

    private void insertLedger(String impressionId, String entryType, long amount, String adjustmentRef) {
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at, adjustment_ref)
                        VALUES (:impressionId, :entryType, :amount, 'KRW', DATE '2027-01-01',
                                'CPM_V1', TIMESTAMPTZ '2027-01-01 00:00:00Z', :adjustmentRef)
                        """)
                .param("impressionId", impressionId)
                .param("entryType", entryType)
                .param("amount", amount)
                .param("adjustmentRef", adjustmentRef)
                .update();
    }

    private void insertDecision(String decisionId, String sessionId, String breakId) {
        jdbc.sql("""
                        INSERT INTO ad_decision (decision_id, session_id, break_id, fingerprint, outcome, reason,
                                                 decided_at, play_until, receive_until, remaining_sec, fallback,
                                                 signing_key_id)
                        VALUES (:decisionId, :sessionId, :breakId, 'fp', 'NO_FILL', 'NO_ELIGIBLE_AD',
                                TIMESTAMPTZ '2027-01-01 00:00:00Z', TIMESTAMPTZ '2027-01-01 00:15:00Z',
                                TIMESTAMPTZ '2027-01-08 00:00:00Z', 60, 'SLATE', 'k1')
                        """)
                .param("decisionId", decisionId)
                .param("sessionId", sessionId)
                .param("breakId", breakId)
                .update();
    }
}
