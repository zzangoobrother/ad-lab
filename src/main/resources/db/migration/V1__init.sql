-- 광고 결정, 이벤트 수집, 원장의 초기 스키마.
-- 금액은 milli-KRW bigint, 시각은 timestamptz.

CREATE TABLE campaign (
    campaign_id text        PRIMARY KEY,
    status      text        NOT NULL CHECK (status IN ('DRAFT', 'ACTIVE', 'PAUSED', 'ENDED')),
    starts_at   timestamptz NOT NULL,
    ends_at     timestamptz NOT NULL,
    priority    integer     NOT NULL,
    version     bigint      NOT NULL,
    CHECK (ends_at > starts_at)
);

-- 버전별 정책. 빈 배열은 "모두 허용"이다.
CREATE TABLE campaign_policy (
    campaign_id   text   NOT NULL REFERENCES campaign (campaign_id),
    version       bigint NOT NULL,
    cpm_krw       bigint NOT NULL CHECK (cpm_krw > 0),
    placement_ids text[] NOT NULL,
    device_types  text[] NOT NULL,
    PRIMARY KEY (campaign_id, version)
);

CREATE TABLE creative (
    creative_id  text    PRIMARY KEY,
    campaign_id  text    NOT NULL REFERENCES campaign (campaign_id),
    duration_sec integer NOT NULL CHECK (duration_sec > 0),
    media_ref    text    NOT NULL,
    approved     boolean NOT NULL,
    enabled      boolean NOT NULL
);

CREATE TABLE placement (
    placement_id     text    PRIMARY KEY,
    content_type     text    NOT NULL CHECK (content_type IN ('LIVE', 'VOD')),
    device_types     text[]  NOT NULL,
    max_ads          integer NOT NULL CHECK (max_ads > 0),
    max_duration_sec integer NOT NULL CHECK (max_duration_sec > 0),
    fallback         text    NOT NULL CHECK (fallback IN ('SLATE', 'SKIP'))
);

CREATE TABLE ad_decision (
    decision_id   text        PRIMARY KEY,
    session_id    text        NOT NULL,
    break_id      text        NOT NULL,
    fingerprint   text        NOT NULL,
    outcome       text        NOT NULL CHECK (outcome IN ('FILLED', 'PARTIAL', 'NO_FILL')),
    reason        text,
    decided_at    timestamptz NOT NULL,
    play_until    timestamptz NOT NULL,
    receive_until timestamptz NOT NULL,
    remaining_sec integer     NOT NULL CHECK (remaining_sec >= 0),
    fallback      text CHECK (fallback IN ('SLATE', 'SKIP')),
    -- 재시도 때 같은 추적 토큰을 다시 만들려면 처음 쓴 서명 키를 알아야 한다
    signing_key_id text       NOT NULL,
    CONSTRAINT ux_decision_break UNIQUE (session_id, break_id)
);

-- 결정 시점의 광고 조건 스냅샷. DSP 광고도 담으므로 campaign, creative를 참조하지 않는다.
CREATE TABLE served_ad (
    impression_id  text    PRIMARY KEY,
    decision_id    text    NOT NULL REFERENCES ad_decision (decision_id),
    slot_index     integer NOT NULL CHECK (slot_index >= 0),
    source         text    NOT NULL CHECK (source IN ('DIRECT', 'DSP')),
    campaign_ref   text    NOT NULL,
    creative_ref   text    NOT NULL,
    cpm_krw        bigint  NOT NULL CHECK (cpm_krw > 0),
    currency       text    NOT NULL CHECK (currency = 'KRW'),
    billing_policy text    NOT NULL,
    media_ref      text    NOT NULL,
    duration_sec   integer NOT NULL CHECK (duration_sec > 0),
    CONSTRAINT ux_served_slot UNIQUE (decision_id, slot_index)
);

-- 수신 위치마다 한 건. 파싱할 수 없는 메시지는 ID가 없고, 값이 null인 메시지는 원문도 없다.
CREATE TABLE event_receipt (
    source_log   text        NOT NULL,
    partition_no integer     NOT NULL,
    log_offset   bigint      NOT NULL,
    disposition  text        NOT NULL CHECK (disposition IN
        ('DUPLICATE', 'QUARANTINED', 'PENDING_MATCH', 'METRIC_ONLY', 'CHARGED', 'BUSINESS_DUPLICATE')),
    publisher_id text,
    event_id     text,
    raw_payload  bytea,
    reason       text,
    received_at  timestamptz NOT NULL,
    PRIMARY KEY (source_log, partition_no, log_offset)
);

-- sync 수락 방식의 수신 위치("sync", 0, 시퀀스 값)
CREATE SEQUENCE sync_receipt_offset;

CREATE TABLE event_identity (
    publisher_id   text        NOT NULL,
    event_id       text        NOT NULL,
    payload_hash   text        NOT NULL,
    impression_id  text        NOT NULL,
    type           text        NOT NULL CHECK (type IN
        ('IMPRESSION', 'START', 'FIRST_QUARTILE', 'MIDPOINT', 'THIRD_QUARTILE', 'COMPLETE', 'ERROR', 'SKIP')),
    occurred_at    timestamptz NOT NULL,
    received_at    timestamptz NOT NULL,
    schema_version integer     NOT NULL,
    state          text        NOT NULL CHECK (state IN
        ('PENDING_MATCH', 'QUARANTINED', 'METRIC_ONLY', 'CHARGED', 'BUSINESS_DUPLICATE')),
    reason         text,
    PRIMARY KEY (publisher_id, event_id)
);

CREATE INDEX ix_event_identity_pending
    ON event_identity (received_at) WHERE state = 'PENDING_MATCH';

CREATE TABLE impression_event (
    impression_id text        NOT NULL,
    type          text        NOT NULL,
    occurred_at   timestamptz NOT NULL,
    publisher_id  text        NOT NULL,
    event_id      text        NOT NULL,
    PRIMARY KEY (impression_id, type)
);

-- 원장은 추가만 한다. 정정은 ADJUSTMENT 행으로 남긴다.
CREATE TABLE ledger (
    entry_id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    impression_id    text        NOT NULL,
    entry_type       text        NOT NULL CHECK (entry_type IN ('CHARGE', 'ADJUSTMENT')),
    amount_milli_krw bigint      NOT NULL,
    currency         text        NOT NULL CHECK (currency = 'KRW'),
    business_date    date        NOT NULL,
    billing_policy   text        NOT NULL,
    created_at       timestamptz NOT NULL,
    adjustment_ref   text,
    CONSTRAINT ck_ledger_charge_amount CHECK (entry_type <> 'CHARGE' OR amount_milli_krw >= 0),
    CONSTRAINT ck_ledger_adjustment_ref CHECK (entry_type <> 'ADJUSTMENT' OR adjustment_ref IS NOT NULL)
);

CREATE UNIQUE INDEX ux_charge_per_impression
    ON ledger (impression_id) WHERE entry_type = 'CHARGE';
CREATE UNIQUE INDEX ux_adjustment_ref
    ON ledger (adjustment_ref) WHERE entry_type = 'ADJUSTMENT';

-- 확정한 값은 고치지 않는다. 행 트리거라 TRUNCATE는 막지 않는다.
CREATE FUNCTION reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% 표는 %를 허용하지 않는다', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

-- 정책 변경은 새 버전 추가로, 원장 정정은 ADJUSTMENT 추가로 한다
CREATE TRIGGER tr_campaign_policy_immutable BEFORE UPDATE OR DELETE ON campaign_policy
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tr_ledger_immutable BEFORE UPDATE OR DELETE ON ledger
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

-- 결정과 스냅샷은 보존 기간이 지나면 지울 수 있어야 하므로 UPDATE만 막는다
CREATE TRIGGER tr_ad_decision_immutable BEFORE UPDATE ON ad_decision
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER tr_served_ad_immutable BEFORE UPDATE ON served_ad
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
