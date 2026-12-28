-- 로컬에서 흐름을 확인하는 합성 데이터. 여러 번 실행해도 결과가 같다.
-- 표는 애플리케이션이 처음 뜰 때 Flyway가 만든다.
BEGIN;

INSERT INTO placement (placement_id, content_type, device_types, max_ads, max_duration_sec, fallback)
VALUES ('live-midroll', 'LIVE', '{}', 2, 60, 'SLATE'),
       ('vod-preroll', 'VOD', '{}', 2, 60, 'SKIP')
ON CONFLICT (placement_id) DO NOTHING;

INSERT INTO campaign (campaign_id, status, starts_at, ends_at, priority, version)
VALUES ('demo-cmp-a', 'ACTIVE', TIMESTAMPTZ '2026-01-01 00:00:00+09', TIMESTAMPTZ '2099-01-01 00:00:00+09', 2, 1),
       ('demo-cmp-b', 'ACTIVE', TIMESTAMPTZ '2026-01-01 00:00:00+09', TIMESTAMPTZ '2099-01-01 00:00:00+09', 1, 1)
ON CONFLICT (campaign_id) DO NOTHING;

-- demo-cmp-b는 LIVE 지면에만 나간다. VOD 지면의 남는 자리는 mock DSP에 묻는다.
-- 정책은 수정할 수 없으므로(트리거) 이미 있으면 그대로 둔다.
INSERT INTO campaign_policy (campaign_id, version, cpm_krw, placement_ids, device_types)
VALUES ('demo-cmp-a', 1, 10000, '{}', '{}'),
       ('demo-cmp-b', 1, 9000, '{live-midroll}', '{}')
ON CONFLICT (campaign_id, version) DO NOTHING;

INSERT INTO creative (creative_id, campaign_id, duration_sec, media_ref, approved, enabled)
VALUES ('demo-cr-a', 'demo-cmp-a', 30, 'https://media.example/demo-cr-a.mp4', TRUE, TRUE),
       ('demo-cr-b', 'demo-cmp-b', 30, 'https://media.example/demo-cr-b.mp4', TRUE, TRUE)
ON CONFLICT (creative_id) DO NOTHING;

COMMIT;
