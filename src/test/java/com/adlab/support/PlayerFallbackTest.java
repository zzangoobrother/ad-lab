package com.adlab.support;

import static com.adlab.support.PlayerSimulator.Cause.DENIED;
import static com.adlab.support.PlayerSimulator.Cause.FILLED;
import static com.adlab.support.PlayerSimulator.Cause.NO_FILL;
import static com.adlab.support.PlayerSimulator.Cause.PARTIAL;
import static com.adlab.support.PlayerSimulator.Cause.TECHNICAL_ERROR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.PlayerSimulator.Ad;
import com.adlab.support.PlayerSimulator.AdBreak;
import com.adlab.support.PlayerSimulator.ContentType;
import com.adlab.support.PlayerSimulator.EventDelivery;
import com.adlab.support.PlayerSimulator.Playback;
import com.adlab.support.PlayerSimulator.Skipped;
import com.adlab.support.PlayerSimulator.Slate;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.json.JsonMapper;

/** 서버가 실패하거나 거절할 때의 재생 흐름(FR-06). 응답을 정해 둔 가짜 서버를 쓴다. */
@Timeout(30)
class PlayerFallbackTest {

    private static final Duration TIMEOUT = Duration.ofMillis(500);

    private final Stub server = new Stub();
    private final PlayerSimulator player = player(server.base());

    @AfterEach
    void close() {
        player.close();
        server.close();
    }

    private static PlayerSimulator player(URI base) {
        return new PlayerSimulator(base, base, "token", "player",
                Map.of("live", ContentType.LIVE, "vod", ContentType.VOD), TIMEOUT);
    }

    private static AdBreak adBreak(String placementId) {
        return new AdBreak("ps-1", "b-1", placementId, "CTV", 2, 60);
    }

    @Test
    @DisplayName("503이면 LIVE는 slate 60초, VOD는 건너뛰고 원인은 TECHNICAL_ERROR다")
    void fallsBackOnUnavailable() {
        server.decision(503, "{}");

        Playback live = player.play(adBreak("live"));
        Playback vod = player.play(adBreak("vod"));

        assertThat(live.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(live.segments()).containsExactly(new Slate(60));
        assertThat(vod.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(vod.segments()).containsExactly(new Skipped(60));
        // 결정 요청은 다시 보내지 않는다
        assertThat(server.decisionRequests()).hasSize(2);
        assertThat(server.eventRequests()).isEmpty();
    }

    @Test
    @DisplayName("서버가 응답하지 않으면 시간 제한 뒤에 대체 재생한다")
    void fallsBackOnNoResponse() {
        server.hangDecision();

        long started = System.nanoTime();
        Playback live = player.play(adBreak("live"));

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(TIMEOUT, TIMEOUT.multipliedBy(4));
        assertThat(live.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(live.segments()).containsExactly(new Slate(60));
        Playback vod = player.play(adBreak("vod"));
        assertThat(vod.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(vod.segments()).containsExactly(new Skipped(60));
    }

    @Test
    @DisplayName("헤더만 오고 본문이 끝나지 않아도 시간 제한 뒤에 대체 재생한다")
    void fallsBackOnStalledBody() {
        server.stallDecisionBody();

        Playback live = player.play(adBreak("live"));

        assertThat(live.cause()).isEqualTo(TECHNICAL_ERROR);
        assertThat(live.segments()).containsExactly(new Slate(60));
    }

    @Test
    @DisplayName("연결이 거절돼도 대체 재생한다")
    void fallsBackOnConnectionRefused() throws IOException {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        try (PlayerSimulator unreachable = player(URI.create("http://127.0.0.1:" + closedPort))) {
            Playback live = unreachable.play(adBreak("live"));
            Playback vod = unreachable.play(adBreak("vod"));

            assertThat(live.cause()).isEqualTo(TECHNICAL_ERROR);
            assertThat(live.segments()).containsExactly(new Slate(60));
            assertThat(vod.segments()).containsExactly(new Skipped(60));
        }
    }

    @Test
    @DisplayName("401과 403이면 광고도 대체 재생도 없이 중단한다")
    void stopsWhenDenied() {
        for (int status : new int[] {401, 403}) {
            server.decision(status, "{}");
            for (String placement : new String[] {"live", "vod"}) {
                Playback playback = player.play(adBreak(placement));

                assertThat(playback.cause()).isEqualTo(DENIED);
                assertThat(playback.segments()).isEmpty();
            }
        }
        assertThat(server.eventRequests()).isEmpty();
    }

    @Test
    @DisplayName("401과 403은 본문이 끝나지 않아도 헤더를 받은 때 중단한다")
    void stopsWhenDeniedBeforeBody() {
        server.stallDecisionBody();
        for (int status : new int[] {401, 403}) {
            server.decisionStatus(status);
            for (String placement : new String[] {"live", "vod"}) {
                long started = System.nanoTime();

                Playback playback = player.play(adBreak(placement));

                assertThat(playback.cause()).as("%d %s", status, placement).isEqualTo(DENIED);
                assertThat(playback.segments()).isEmpty();
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(TIMEOUT);
            }
        }
    }

    @Test
    @DisplayName("400, 409, 410, 500은 재시도하지 않고 TECHNICAL_ERROR로 대체 재생한다")
    void fallsBackOnClientAndServerErrors() {
        int sent = 0;
        for (int status : new int[] {400, 409, 410, 500}) {
            server.decision(status, "{}");

            Playback live = player.play(adBreak("live"));

            assertThat(live.cause()).isEqualTo(TECHNICAL_ERROR);
            assertThat(live.segments()).containsExactly(new Slate(60));
            assertThat(server.decisionRequests()).hasSize(++sent);
        }
    }

    @Test
    @DisplayName("해석할 수 없는 200이나 구간보다 긴 광고는 TECHNICAL_ERROR로 대체 재생한다")
    void fallsBackOnBrokenResponse() {
        for (String body : new String[] {"not-json", "{}", decision("FILLED", ad("imp-1", 61)),
                decision("UNKNOWN", ad("imp-1", 30)),
                // outcome과 광고 목록이 모순되는 응답
                decision("NO_FILL", ad("imp-1", 30)), decision("FILLED"), decision("PARTIAL"),
                decision("PARTIAL", ad("imp-1", 31), ad("imp-2", 30)),
                decision("FILLED", ad("imp-1", 30), ad("imp-2", Integer.MAX_VALUE)),
                // 요청한 2개보다 많은 광고
                decision("FILLED", ad("imp-1", 20), ad("imp-2", 20), ad("imp-3", 20))}) {
            server.decision(200, body);

            Playback live = player.play(adBreak("live"));

            assertThat(live.cause()).as(body).isEqualTo(TECHNICAL_ERROR);
            assertThat(live.segments()).containsExactly(new Slate(60));
        }
        assertThat(server.eventRequests()).isEmpty();
    }

    @Test
    @DisplayName("정상 NO_FILL은 기술 오류와 원인이 다르고 재생 모양은 같다")
    void distinguishesNoFillFromTechnicalError() {
        server.decision(200, decision("NO_FILL"));
        Playback noFillLive = player.play(adBreak("live"));
        Playback noFillVod = player.play(adBreak("vod"));
        server.decision(503, "{}");
        Playback failedLive = player.play(adBreak("live"));

        assertThat(noFillLive.cause()).isEqualTo(NO_FILL);
        assertThat(noFillLive.segments()).containsExactly(new Slate(60));
        assertThat(noFillVod.cause()).isEqualTo(NO_FILL);
        assertThat(noFillVod.segments()).containsExactly(new Skipped(60));
        assertThat(failedLive.cause()).isEqualTo(TECHNICAL_ERROR).isNotEqualTo(noFillLive.cause());
        assertThat(failedLive.segments()).isEqualTo(noFillLive.segments());
    }

    @Test
    @DisplayName("LIVE는 모자란 시간만 slate로 채우고, VOD는 받은 광고만 재생한다")
    void fillsRemainingTime() {
        server.decision(200, decision("PARTIAL", ad("imp-1", 30)));

        Playback live = player.play(adBreak("live"));
        Playback vod = player.play(adBreak("vod"));

        Ad expected = new Ad("imp-1", 30, "https://media.example/imp-1.mp4", "token-imp-1");
        assertThat(live.cause()).isEqualTo(PARTIAL);
        assertThat(live.segments()).containsExactly(expected, new Slate(30));
        assertThat(vod.segments()).containsExactly(expected, new Skipped(30));
    }

    @Test
    @DisplayName("광고마다 IMPRESSION부터 COMPLETE까지 보내고 slate는 이벤트를 만들지 않는다")
    void reportsAdEventsOnly() {
        server.decision(200, decision("PARTIAL", ad("imp-1", 30)));

        Playback live = player.play(adBreak("live"));

        assertThat(live.events()).extracting(EventDelivery::type)
                .containsExactly("IMPRESSION", "START", "FIRST_QUARTILE", "MIDPOINT", "THIRD_QUARTILE", "COMPLETE");
        assertThat(live.events()).allMatch(event -> event.accepted() && event.attempts() == 1
                && event.impressionId().equals("imp-1"));
        assertThat(live.events()).extracting(EventDelivery::eventId).doesNotHaveDuplicates();
        assertThat(server.eventRequests()).hasSize(6)
                .allSatisfy(body -> assertThat(body).contains("\"trackingToken\":\"token-imp-1\""));
    }

    @Test
    @DisplayName("503과 429는 같은 본문으로 다시 보낸다")
    void retriesEventsWithSameBody() {
        server.decision(200, decision("FILLED", ad("imp-1", 60)));
        server.eventStatuses(503, 429);

        Playback live = player.play(adBreak("live"));

        EventDelivery impression = live.events().getFirst();
        assertThat(impression.attempts()).isEqualTo(3);
        assertThat(impression.accepted()).isTrue();
        assertThat(server.eventRequests().subList(0, 3)).containsOnly(server.eventRequests().getFirst());
    }

    @Test
    @DisplayName("이벤트 전송이 계속 실패해도 정해진 횟수만 보내고 재생은 끝까지 간다")
    void keepsPlayingWhenEventsFail() {
        server.decision(200, decision("FILLED", ad("imp-1", 30), ad("imp-2", 30)));
        server.alwaysEventStatus(503);

        Playback live = player.play(adBreak("live"));

        assertThat(live.cause()).isEqualTo(FILLED);
        assertThat(live.segments()).hasSize(2);
        assertThat(live.events()).hasSize(12).allMatch(event -> !event.accepted() && event.attempts() == 3);
    }

    @Test
    @DisplayName("400과 403으로 거절된 이벤트는 다시 보내지 않고 재생을 계속한다")
    void doesNotRetryRejectedEvents() {
        server.decision(200, decision("FILLED", ad("imp-1", 60)));
        int sent = 0;
        for (int status : new int[] {400, 403}) {
            server.alwaysEventStatus(status);

            Playback live = player.play(adBreak("live"));

            assertThat(live.segments()).hasSize(1);
            assertThat(live.events()).hasSize(6).allMatch(event -> !event.accepted() && event.attempts() == 1);
            assertThat(server.eventRequests()).hasSize(sent += 6);
        }
    }

    @Test
    @DisplayName("거절된 이벤트의 응답 본문이 끝나지 않아도 상태만 보고 다시 보내지 않는다")
    void doesNotWaitForRejectedEventBody() {
        server.decision(200, decision("FILLED", ad("imp-1", 60)));
        server.alwaysEventStatus(400);
        server.stallEventBody();

        Playback live = player.play(adBreak("live"));

        assertThat(live.events()).hasSize(6).allMatch(event -> !event.accepted() && event.attempts() == 1);
        assertThat(server.eventRequests()).hasSize(6);
    }

    private static String ad(String impressionId, int durationSec) {
        return """
                {"slotIndex":0,"impressionId":"%1$s","source":"DIRECT","durationSec":%2$d,\
                "mediaRef":"https://media.example/%1$s.mp4","trackingToken":"token-%1$s"}"""
                .formatted(impressionId, durationSec);
    }

    private static String decision(String outcome, String... ads) {
        return "{\"decisionId\":\"dec-1\",\"outcome\":\"%s\",\"ads\":[%s]}".formatted(outcome, String.join(",", ads));
    }

    /** 정해 둔 상태와 본문으로 답하는 서버. */
    private static final class Stub implements AutoCloseable {

        private final HttpServer http;
        private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private final CountDownLatch released = new CountDownLatch(1);
        private final List<String> decisionRequests = new CopyOnWriteArrayList<>();
        private final List<String> eventRequests = new CopyOnWriteArrayList<>();
        private final Deque<Integer> eventStatuses = new ArrayDeque<>();
        private volatile int defaultEventStatus = 202;
        private volatile int status = 200;
        private volatile String body = "{}";
        private volatile boolean hang;
        private volatile boolean stall;
        private volatile boolean stallEvents;

        Stub() {
            try {
                http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            http.setExecutor(executor);
            http.createContext("/v1/ad-decisions", exchange -> {
                decisionRequests.add(new String(exchange.getRequestBody().readAllBytes(), UTF_8));
                if (hang) {
                    await();
                    return;
                }
                byte[] bytes = body.getBytes(UTF_8);
                exchange.sendResponseHeaders(status, bytes.length);
                if (stall) {
                    exchange.getResponseBody().flush();
                    await();
                    return;
                }
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            http.createContext("/v1/ad-events", exchange -> {
                String request = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                JsonMapper.builder().build().readTree(request);
                eventRequests.add(request);
                Integer next;
                synchronized (eventStatuses) {
                    next = eventStatuses.poll();
                }
                exchange.sendResponseHeaders(next != null ? next : defaultEventStatus, stallEvents ? 10 : -1);
                if (stallEvents) {
                    exchange.getResponseBody().flush();
                    await();
                    return;
                }
                exchange.close();
            });
            http.start();
        }

        URI base() {
            return URI.create("http://127.0.0.1:" + http.getAddress().getPort());
        }

        void decision(int status, String body) {
            this.status = status;
            this.body = body;
        }

        void hangDecision() {
            hang = true;
        }

        void decisionStatus(int status) {
            this.status = status;
        }

        void stallDecisionBody() {
            stall = true;
            body = "{\"outcome\":\"NO_FILL\",\"ads\":[]}";
        }

        void stallEventBody() {
            stallEvents = true;
        }

        void eventStatuses(Integer... statuses) {
            eventStatuses.addAll(List.of(statuses));
        }

        void alwaysEventStatus(int status) {
            defaultEventStatus = status;
        }

        List<String> decisionRequests() {
            return decisionRequests;
        }

        List<String> eventRequests() {
            return eventRequests;
        }

        private void await() {
            try {
                released.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void close() {
            released.countDown();
            http.stop(0);
            executor.shutdownNow();
        }
    }
}
