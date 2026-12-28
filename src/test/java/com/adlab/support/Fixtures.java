package com.adlab.support;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.springframework.boot.test.context.TestComponent;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 테스트 기준 데이터를 넣는다. 테스트에서 {@code @Autowired}로 받아 쓴다. */
@TestComponent
public class Fixtures {

    private final JdbcClient jdbc;
    private final Clock clock;

    Fixtures(JdbcClient jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    /** 모든 기기를 허용하는 지면. contentType은 LIVE/VOD, fallback은 SLATE/SKIP. */
    public void placement(String id, String contentType, int maxAds, int maxDurationSec, String fallback) {
        jdbc.sql("""
                        INSERT INTO placement (placement_id, content_type, device_types, max_ads, max_duration_sec, fallback)
                        VALUES (:id, :contentType, '{}', :maxAds, :maxDurationSec, :fallback)
                        """)
                .param("id", id)
                .param("contentType", contentType)
                .param("maxAds", maxAds)
                .param("maxDurationSec", maxDurationSec)
                .param("fallback", fallback)
                .update();
    }

    /** 앞뒤 하루 동안 유효한 ACTIVE 캠페인과 1번 정책(모든 지면·기기)을 넣는다. */
    public void campaign(String id, int priority, long cpmKrw) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        jdbc.sql("""
                        INSERT INTO campaign (campaign_id, status, starts_at, ends_at, priority, version)
                        VALUES (:id, 'ACTIVE', :startsAt, :endsAt, :priority, 1)
                        """)
                .param("id", id)
                .param("startsAt", toTimestamp(now.minus(Duration.ofDays(1))))
                .param("endsAt", toTimestamp(now.plus(Duration.ofDays(1))))
                .param("priority", priority)
                .update();
        jdbc.sql("""
                        INSERT INTO campaign_policy (campaign_id, version, cpm_krw, placement_ids, device_types)
                        VALUES (:id, 1, :cpmKrw, '{}', '{}')
                        """)
                .param("id", id)
                .param("cpmKrw", cpmKrw)
                .update();
    }

    /** 승인되고 활성인 소재. */
    public void creative(String id, String campaignId, int durationSec) {
        jdbc.sql("""
                        INSERT INTO creative (creative_id, campaign_id, duration_sec, media_ref, approved, enabled)
                        VALUES (:id, :campaignId, :durationSec, :mediaRef, TRUE, TRUE)
                        """)
                .param("id", id)
                .param("campaignId", campaignId)
                .param("durationSec", durationSec)
                .param("mediaRef", "https://media.example/" + id + ".mp4")
                .update();
    }

    // PostgreSQL JDBC 드라이버는 Instant를 직접 받지 않는다
    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
