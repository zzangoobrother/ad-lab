package com.adlab.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 광고 구간 하나를 재생하는 가상 플레이어(FR-06).
 *
 * <p>서버가 살아 있어야 대체 재생을 할 수 있는 구조가 되지 않도록, 지면별 정책과 요청 시간 제한을
 * 플레이어가 스스로 갖는다. LIVE는 구간 길이를 지켜야 하므로 모자란 시간을 slate로 채우고, VOD는
 * 건너뛰고 콘텐츠로 돌아간다. 인증·권한 실패(401, 403)에는 광고도 대체 재생도 하지 않는다.
 *
 * <p>실제로 시간을 흘려보내지 않고 재생 목록과 보낸 이벤트만 돌려준다.
 */
public final class PlayerSimulator implements AutoCloseable {

    public enum ContentType { LIVE, VOD }

    public enum Cause { FILLED, PARTIAL, NO_FILL, TECHNICAL_ERROR, DENIED }

    public sealed interface Segment {
        int durationSec();
    }

    public record Ad(String impressionId, int durationSec, String mediaRef, String trackingToken)
            implements Segment {
    }

    /** 대체 화면. 광고가 아니므로 추적 이벤트를 만들지 않는다. */
    public record Slate(int durationSec) implements Segment {
    }

    /** 재생하지 않고 콘텐츠로 넘어간 시간. */
    public record Skipped(int durationSec) implements Segment {
    }

    public record AdBreak(String playbackSessionId, String breakId, String placementId, String deviceType,
            int requestedAds, int durationSec) {
    }

    public record EventDelivery(String eventId, String impressionId, String type, int attempts, boolean accepted) {
    }

    public record Playback(Cause cause, List<Segment> segments, List<EventDelivery> events) {
    }

    private static final List<String> EVENT_TYPES =
            List.of("IMPRESSION", "START", "FIRST_QUARTILE", "MIDPOINT", "THIRD_QUARTILE", "COMPLETE");
    private static final int MAX_EVENT_ATTEMPTS = 3;
    private static final Duration RETRY_BACKOFF = Duration.ofMillis(50);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final HttpClient http;
    private final URI decisionUri;
    private final URI eventUri;
    private final String clientToken;
    private final String source;
    private final Map<String, ContentType> placements;
    private final Duration requestTimeout;

    public PlayerSimulator(URI decisionBase, URI eventBase, String clientToken, String source,
            Map<String, ContentType> placements, Duration requestTimeout) {
        this.decisionUri = decisionBase.resolve("/v1/ad-decisions");
        this.eventUri = eventBase.resolve("/v1/ad-events");
        this.clientToken = clientToken;
        this.source = source;
        this.placements = Map.copyOf(placements);
        this.requestTimeout = requestTimeout;
        this.http = HttpClient.newBuilder().connectTimeout(requestTimeout).build();
    }

    public Playback play(AdBreak adBreak) {
        ContentType contentType = placements.get(adBreak.placementId());
        if (contentType == null) {
            throw new IllegalArgumentException("사전 정책이 없는 지면입니다: " + adBreak.placementId());
        }
        Response response = post(decisionUri, decisionBody(adBreak, contentType));
        if (response != null && denied(response.status())) {
            return new Playback(Cause.DENIED, List.of(), List.of());
        }
        // 결정은 다시 요청하지 않는다. 광고 구간은 이미 시작됐다
        Decision decision = response != null && response.status() == 200
                ? parse(response.body(), adBreak)
                : null;
        if (decision == null) {
            decision = new Decision(Cause.TECHNICAL_ERROR, List.of());
        }

        List<Segment> segments = new ArrayList<>();
        List<EventDelivery> events = new ArrayList<>();
        int remaining = adBreak.durationSec();
        for (Ad ad : decision.ads()) {
            segments.add(ad);
            remaining -= ad.durationSec();
            // 이벤트를 저장하지 못해도 재생은 계속한다
            for (String type : EVENT_TYPES) {
                events.add(deliver(ad, type));
            }
        }
        if (remaining > 0) {
            segments.add(contentType == ContentType.LIVE ? new Slate(remaining) : new Skipped(remaining));
        }
        return new Playback(decision.cause(), List.copyOf(segments), List.copyOf(events));
    }

    @Override
    public void close() {
        // 응답하지 않는 서버의 연결이 남아 있어도 기다리지 않는다
        http.shutdownNow();
    }

    private record Decision(Cause cause, List<Ad> ads) {
    }

    private record Response(int status, String body) {
    }

    private String decisionBody(AdBreak adBreak, ContentType contentType) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("playbackSessionId", adBreak.playbackSessionId());
        body.put("breakId", adBreak.breakId());
        body.put("placementId", adBreak.placementId());
        body.put("deviceType", adBreak.deviceType());
        body.put("contentType", contentType.name());
        body.put("viewerKey", "synthetic-viewer");
        body.put("requestedAds", adBreak.requestedAds());
        body.put("breakDurationSec", adBreak.durationSec());
        return JSON.writeValueAsString(body);
    }

    // 믿고 재생할 수 없는 응답이면 null이다
    private static Decision parse(String body, AdBreak adBreak) {
        try {
            JsonNode node = JSON.readTree(body);
            Cause cause = switch (node.path("outcome").stringValue()) {
                case "FILLED" -> Cause.FILLED;
                case "PARTIAL" -> Cause.PARTIAL;
                case "NO_FILL" -> Cause.NO_FILL;
                default -> null;
            };
            if (cause == null || !node.path("ads").isArray()) {
                return null;
            }
            List<JsonNode> items = new ArrayList<>();
            node.path("ads").forEach(items::add);
            if (items.size() > adBreak.requestedAds()) {
                return null;
            }
            items.sort(Comparator.comparingInt(item -> item.path("slotIndex").intValue()));
            List<Ad> ads = new ArrayList<>();
            // 비정상적으로 긴 광고를 더해도 넘치지 않게 long으로 더한다
            long total = 0;
            for (JsonNode item : items) {
                Ad ad = new Ad(item.path("impressionId").stringValue(), item.path("durationSec").intValue(),
                        item.path("mediaRef").stringValue(), item.path("trackingToken").stringValue());
                total += ad.durationSec();
                if (ad.durationSec() <= 0 || total > adBreak.durationSec()) {
                    return null;
                }
                ads.add(ad);
            }
            // NO_FILL이면 광고가 없어야 하고, FILLED와 PARTIAL이면 있어야 한다
            if (ads.isEmpty() != (cause == Cause.NO_FILL)) {
                return null;
            }
            return new Decision(cause, ads);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private EventDelivery deliver(Ad ad, String type) {
        String eventId = "evt-" + UUID.randomUUID();
        // 다시 보낼 때 내용이 달라지면 서버가 충돌로 격리하므로 본문을 한 번만 만든다
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("schemaVersion", 1);
        event.put("eventId", eventId);
        event.put("source", source);
        event.put("impressionId", ad.impressionId());
        event.put("type", type);
        event.put("occurredAt", Instant.now().toString());
        event.put("trackingToken", ad.trackingToken());
        String body = JSON.writeValueAsString(event);

        int attempts = 0;
        while (true) {
            attempts++;
            Response response = post(eventUri, body);
            if (response != null && response.status() == 202) {
                return new EventDelivery(eventId, ad.impressionId(), type, attempts, true);
            }
            // 응답이 없으면 저장했는지 알 수 없으므로 503처럼 같은 ID로 다시 보낸다
            OptionalInt status = response == null ? OptionalInt.empty() : OptionalInt.of(response.status());
            boolean retryable = status.isEmpty() || status.getAsInt() == 503 || status.getAsInt() == 429;
            if (!retryable || attempts == MAX_EVENT_ATTEMPTS || !pause(RETRY_BACKOFF.multipliedBy(attempts))) {
                return new EventDelivery(eventId, ad.impressionId(), type, attempts, false);
            }
        }
    }

    private static boolean denied(int status) {
        return status == 401 || status == 403;
    }

    // 본문은 결정(200)에만 필요하고 나머지는 상태만으로 판단이 끝난다. 본문을 기다리면, 본문이 멈췄을 때
    // 시간 초과가 되어 인증 거절에도 대체 재생을 하거나 거절된 이벤트를 다시 보낸다
    private static HttpResponse.BodyHandler<String> bodyOfDecision() {
        HttpResponse.BodyHandler<String> text = HttpResponse.BodyHandlers.ofString();
        return info -> info.statusCode() == 200 ? text.apply(info) : new Discard();
    }

    /** 본문을 받지 않고 바로 끝낸다. */
    private static final class Discard implements HttpResponse.BodySubscriber<String> {

        @Override
        public CompletionStage<String> getBody() {
            return CompletableFuture.completedStage("");
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.cancel();
        }

        @Override
        public void onNext(List<ByteBuffer> item) {
        }

        @Override
        public void onError(Throwable throwable) {
        }

        @Override
        public void onComplete() {
        }
    }

    // 시간 제한은 본문을 다 받을 때까지다. 실패하면 null이다
    private Response post(URI uri, String body) {
        HttpRequest request = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .header("X-Client-Token", clientToken)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        CompletableFuture<HttpResponse<String>> sent = null;
        try {
            sent = http.sendAsync(request, bodyOfDecision());
            HttpResponse<String> response = sent.get(requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
            return new Response(response.statusCode(), response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException) {
                return null;
            }
            throw new IllegalStateException(e);
        } catch (TimeoutException e) {
            return null;
        } finally {
            if (sent != null) {
                sent.cancel(true);
            }
        }
    }

    private static boolean pause(Duration duration) {
        try {
            Thread.sleep(duration);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
