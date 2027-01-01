-- 일별 정산과 마감. 금액은 milli-KRW bigint이고 total_krw만 원이다.

-- 날짜마다 한 건. 반올림은 최종 합계에 한 번만 하고 그 차이를 남긴다.
CREATE TABLE billing_statement (
    business_date                  date        PRIMARY KEY,
    source_log                     text        NOT NULL,
    replaced_source_logs           text[]      NOT NULL,
    charge_count                   bigint      NOT NULL,
    charge_milli_krw               bigint      NOT NULL,
    late_count                     bigint      NOT NULL,
    late_milli_krw                 bigint      NOT NULL,
    adjustment_count               bigint      NOT NULL,
    adjustment_milli_krw           bigint      NOT NULL,
    total_milli_krw                bigint      NOT NULL,
    total_krw                      bigint      NOT NULL,
    rounding_milli_krw             bigint      NOT NULL,
    unresolved_count               bigint      NOT NULL,
    unresolved_estimated_milli_krw bigint      NOT NULL,
    unresolved_unknown_count       bigint      NOT NULL,
    review_note                    text,
    finalized_at                   timestamptz NOT NULL,
    CONSTRAINT ck_billing_statement_total
        CHECK (total_milli_krw = charge_milli_krw + late_milli_krw + adjustment_milli_krw),
    CONSTRAINT ck_billing_statement_rounding CHECK (rounding_milli_krw = total_milli_krw - total_krw * 1000),
    CONSTRAINT ck_billing_statement_rounding_range CHECK (rounding_milli_krw BETWEEN -500 AND 500)
);

-- 원장 한 행은 많아야 한 정산에 들어간다. 행마다 드는 검사 비용을 피하려고 외래 키를 두지 않는다.
CREATE TABLE billing_statement_entry (
    entry_id       bigint PRIMARY KEY,
    statement_date date   NOT NULL
);

-- 마감할 때의 토픽 기준 위치(다음 offset)와 지워진 건수.
CREATE TABLE billing_statement_cutoff (
    business_date date    NOT NULL,
    source_log    text    NOT NULL,
    partition_no  integer NOT NULL,
    next_offset   bigint  NOT NULL CHECK (next_offset >= 0),
    lost_count    bigint  NOT NULL CHECK (lost_count >= 0),
    PRIMARY KEY (business_date, source_log, partition_no)
);

-- 정산에 드러낸 미해결 수신 기록. 상태가 달라지면 다시 묻는다.
CREATE TABLE billing_statement_issue (
    source_log          text    NOT NULL,
    partition_no        integer NOT NULL,
    log_offset          bigint  NOT NULL,
    state               text    NOT NULL,
    statement_date      date    NOT NULL,
    reason              text,
    impact              text    NOT NULL CHECK (impact IN ('NONE', 'MISMATCH', 'ESTIMATED', 'UNKNOWN_AMOUNT')),
    estimated_milli_krw bigint,
    PRIMARY KEY (source_log, partition_no, log_offset, state)
);

CREATE TRIGGER tr_billing_statement_immutable BEFORE UPDATE OR DELETE ON billing_statement
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tr_billing_statement_entry_immutable BEFORE UPDATE OR DELETE ON billing_statement_entry
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tr_billing_statement_cutoff_immutable BEFORE UPDATE OR DELETE ON billing_statement_cutoff
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tr_billing_statement_issue_immutable BEFORE UPDATE OR DELETE ON billing_statement_issue
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

-- 미해결 대상은 받을 때 격리했거나 매칭을 기다린 기록뿐이다. 정상 과금한 행은 이 인덱스에 들어가지 않는다.
CREATE INDEX ix_event_receipt_unresolved ON event_receipt (received_at) WHERE disposition IN ('QUARANTINED', 'PENDING_MATCH');

-- 조회 API, 마감, 운영자의 직접 조회가 함께 쓰는 미해결 수신 기록
CREATE VIEW billing_unresolved_receipt AS
SELECT c.source_log, c.partition_no, c.log_offset, c.state, c.reason, c.publisher_id, c.event_id,
       CASE WHEN c.identified THEN c.impression_id END AS impression_id,
       (CASE WHEN c.identified THEN least(c.occurred_at, c.received_at) ELSE c.received_at END
           AT TIME ZONE 'Asia/Seoul')::date AS issue_date,
       CASE WHEN NOT c.identified THEN 'UNKNOWN_AMOUNT'
            WHEN c.type <> 'IMPRESSION' THEN 'NONE'
            WHEN c.reason = 'CHARGE_MISMATCH' THEN 'MISMATCH'
            WHEN EXISTS (SELECT 1 FROM ledger l
                         WHERE l.impression_id = c.impression_id AND l.entry_type = 'CHARGE') THEN 'NONE'
            WHEN s.impression_id IS NOT NULL THEN 'ESTIMATED'
            ELSE 'UNKNOWN_AMOUNT' END AS impact,
       s.cpm_krw AS snapshot_milli_krw
FROM (SELECT r.source_log, r.partition_no, r.log_offset, r.publisher_id, r.event_id, r.received_at,
             CASE WHEN r.disposition = 'QUARANTINED' THEN r.disposition ELSE i.state END AS state,
             CASE WHEN r.disposition = 'QUARANTINED' THEN r.reason ELSE i.reason END AS reason,
             r.event_id IS NOT NULL AND r.reason IS DISTINCT FROM 'PAYLOAD_CONFLICT' AS identified,
             i.impression_id, i.type, i.occurred_at
      FROM event_receipt r
      LEFT JOIN event_identity i ON i.publisher_id = r.publisher_id AND i.event_id = r.event_id
      WHERE r.disposition = 'QUARANTINED'
         OR (r.disposition = 'PENDING_MATCH' AND i.state IN ('PENDING_MATCH', 'QUARANTINED'))) c
LEFT JOIN served_ad s ON c.identified AND s.impression_id = c.impression_id
WHERE NOT EXISTS (SELECT 1 FROM billing_statement_issue b
                  WHERE b.source_log = c.source_log AND b.partition_no = c.partition_no
                    AND b.log_offset = c.log_offset AND b.state = c.state);
