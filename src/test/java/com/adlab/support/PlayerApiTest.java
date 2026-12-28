package com.adlab.support;

import static com.adlab.support.PlayerSimulator.Cause.DENIED;
import static com.adlab.support.PlayerSimulator.Cause.FILLED;
import static com.adlab.support.PlayerSimulator.Cause.NO_FILL;
import static com.adlab.support.PlayerSimulator.Cause.PARTIAL;
import static com.adlab.support.PlayerSimulator.Cause.TECHNICAL_ERROR;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.PlayerSimulator.Ad;
import com.adlab.support.PlayerSimulator.AdBreak;
import com.adlab.support.PlayerSimulator.ContentType;
import com.adlab.support.PlayerSimulator.Playback;
import com.adlab.support.PlayerSimulator.Skipped;
import com.adlab.support.PlayerSimulator.Slate;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;

/** 플레이어가 실제 서버의 결정 API와 이벤트 API를 HTTP로 부르는 흐름. */
@IntegrationTest
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
// 원장까지 바로 확인하려고 요청 안에서 처리한다
@TestPropertySource(properties = "adlab.intake=sync")
class PlayerApiTest {

    @LocalServerPort
    int port;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    private final List<PlayerSimulator> players = new ArrayList<>();

    @AfterEach
    void close() {
        players.forEach(PlayerSimulator::close);
    }

    private PlayerSimulator player(String token) {
        URI base = URI.create("http://127.0.0.1:" + port);
        PlayerSimulator player = new PlayerSimulator(base, base, token, "player",
                Map.of("live", ContentType.LIVE, "vod", ContentType.VOD, "gone", ContentType.LIVE),
                Duration.ofSeconds(10));
        players.add(player);
        return player;
    }

    private void placements() {
        fixtures.placement("live", "LIVE", 2, 60, "SLATE");
        fixtures.placement("vod", "VOD", 2, 60, "SKIP");
    }

    private void campaign(String suffix) {
        fixtures.campaign("cmp-" + suffix, 1, 10_000);
        fixtures.creative("cr-" + suffix, "cmp-" + suffix, 30);
    }

    private static AdBreak adBreak(String breakId, String placementId) {
        return new AdBreak("ps-1", breakId, placementId, "CTV", 2, 60);
    }

    @Test
    @DisplayName("받은 광고를 재생하고 이벤트를 보내면 광고마다 한 번 과금한다")
    void playsAndCharges() {
        placements();
        campaign("a");
        campaign("b");

        Playback playback = player("test-player-token").play(adBreak("b-1", "live"));

        assertThat(playback.cause()).isEqualTo(FILLED);
        assertThat(playback.segments()).hasSize(2).allMatch(segment -> segment instanceof Ad);
        assertThat(playback.events()).hasSize(12).allMatch(event -> event.accepted());
        assertThat(count("ledger")).isEqualTo(2);
        assertThat(count("impression_event")).isEqualTo(12);
    }

    @Test
    @DisplayName("직접 광고가 30초 하나면 LIVE는 slate 30초를 더하고 VOD는 광고만 재생한다")
    void playsPartial() {
        placements();
        campaign("a");
        PlayerSimulator player = player("test-player-token");

        Playback live = player.play(adBreak("b-1", "live"));
        Playback vod = player.play(adBreak("b-2", "vod"));

        assertThat(live.cause()).isEqualTo(PARTIAL);
        assertThat(live.segments()).hasSize(2).last().isEqualTo(new Slate(30));
        assertThat(vod.cause()).isEqualTo(PARTIAL);
        assertThat(vod.segments()).hasSize(2).last().isEqualTo(new Skipped(30));
        // slate는 과금 대상이 아니다
        assertThat(count("ledger")).isEqualTo(2);
    }

    @Test
    @DisplayName("광고가 없으면 NO_FILL이고 원장은 없다")
    void playsNoFill() {
        placements();
        PlayerSimulator player = player("test-player-token");

        Playback live = player.play(adBreak("b-1", "live"));
        Playback vod = player.play(adBreak("b-2", "vod"));

        assertThat(live.cause()).isEqualTo(NO_FILL);
        assertThat(live.segments()).containsExactly(new Slate(60));
        assertThat(vod.cause()).isEqualTo(NO_FILL);
        assertThat(vod.segments()).containsExactly(new Skipped(60));
        assertThat(count("ledger")).isZero();
    }

    @Test
    @DisplayName("토큰이 틀리면 중단하고, 서버가 거절한 지면과 충돌한 요청은 대체 재생한다")
    void handlesRejections() {
        placements();

        Playback denied = player("wrong-token").play(adBreak("b-1", "live"));
        Playback unknownPlacement = player("test-player-token").play(adBreak("b-2", "gone"));
        player("test-player-token").play(adBreak("b-3", "live"));
        // 같은 session과 break에 다른 지면을 보내면 409다
        Playback conflict = player("test-player-token").play(adBreak("b-3", "vod"));

        assertThat(denied.cause()).isEqualTo(DENIED);
        assertThat(denied.segments()).isEmpty();
        assertThat(unknownPlacement.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(unknownPlacement.segments()).containsExactly(new Slate(60));
        assertThat(conflict.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(conflict.segments()).containsExactly(new Skipped(60));
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
