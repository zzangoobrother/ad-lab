package com.adlab.serving.dsp;

import com.adlab.serving.application.ExternalAd;
import com.adlab.serving.dsp.OpenRtbMessages.BidRequest;
import com.adlab.serving.dsp.OpenRtbMessages.Imp;
import com.adlab.serving.dsp.VastParser.InvalidVastException;
import com.adlab.serving.dsp.VastParser.Vast;
import com.adlab.shared.AdMetrics;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig.SlidingWindowType;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandler;
import java.net.http.HttpResponse.BodySubscriber;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** DSP 호출, 시간 예산, 격리, 응답 검증을 담당한다. 재시도하지 않는다. */
@Component
public class DspClient {

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
    /** 원장 합계가 넘치지 않도록 두는 CPM(원) 상한 */
    private static final BigDecimal MAX_PRICE_KRW = BigDecimal.valueOf(1_000_000_000L);
    private static final String CURRENCY = "KRW";
    private static final int MAX_BIDS = 10;

    /** countable이 false면 DSP 탓이 아니므로 서킷 표본에 넣지 않는다. */
    private record Outcome(BidResult result, boolean countable) {
    }

    /** 보낸 호출이면 시작할 때의 동시 호출 수, 보내지 않았으면 0. */
    private static final class InflightSample {
        private int calls;
    }

    private record ValidBid(String impId, long price, String crid, int durationSec, String mediaRef) {
    }

    private final DspProperties properties;
    private final VastParser vastParser;
    private final Semaphore concurrency;
    private final CircuitBreaker circuitBreaker;
    /** 마감 시각 판단에 쓰는 시계 */
    private final LongSupplier nanoTime;
    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    private final JsonMapper json = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final AdMetrics metrics;
    private final AtomicInteger inflight = new AtomicInteger();

    @Autowired
    public DspClient(DspProperties properties, AdMetrics metrics) {
        this(properties, System::nanoTime, metrics);
    }

    DspClient(DspProperties properties) {
        this(properties, System::nanoTime);
    }

    DspClient(DspProperties properties, LongSupplier nanoTime) {
        this(properties, nanoTime, AdMetrics.disabled());
    }

    DspClient(DspProperties properties, LongSupplier nanoTime, AdMetrics metrics) {
        this.metrics = metrics;
        this.nanoTime = nanoTime;
        this.properties = properties;
        this.vastParser = new VastParser(properties.allowedMediaHosts());
        this.concurrency = new Semaphore(properties.maxConcurrent());
        this.circuitBreaker = CircuitBreaker.of("dsp", CircuitBreakerConfig.custom()
                .slidingWindowType(SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(200)
                .minimumNumberOfCalls(200)
                .failureRateThreshold(50)
                .waitDurationInOpenState(properties.openStateDuration())
                .permittedNumberOfCallsInHalfOpenState(3)
                .build());
    }

    long nanoTime() {
        return nanoTime.getAsLong();
    }

    BidResult bid(BidRequest request, Duration budget) {
        return bidBy(request, nanoTime() + budget.toNanos());
    }

    /**
     * 마감 시각까지 본문 수신과 응답 검증을 마치지 못하면 Timeout이다. 마감은 {@link #nanoTime()} 기준이다.
     * 보내기 직전에 남은 시간이 없거나 최소 예산보다 적으면 보내지 않고 Rejected(no_time)다.
     * 요청의 tmax는 보내기 직전의 남은 시간으로 바꿔 보낸다.
     */
    BidResult bidBy(BidRequest request, long deadline) {
        long started = System.nanoTime();
        InflightSample sample = new InflightSample();
        BidResult result = guarded(request, deadline, sample);
        // 지표 기록이 DSP 시간 예산을 쓰지 않도록 결과가 정해지고 허가를 반납한 뒤에 남긴다
        long elapsed = System.nanoTime() - started;
        if (sample.calls > 0) {
            metrics.dspInflight(sample.calls);
        }
        metrics.dspCall(tag(result), elapsed);
        return result;
    }

    private BidResult guarded(BidRequest request, long deadline, InflightSample sample) {
        if (!properties.isolationEnabled()) {
            return exchange(request, deadline, sample).result();
        }
        if (!circuitBreaker.tryAcquirePermission()) {
            return new BidResult.Rejected("circuit_open");
        }
        if (!concurrency.tryAcquire()) {
            // 우리 쪽 거절은 DSP 상태가 아니므로 기록하지 않고 허가만 반납한다
            circuitBreaker.releasePermission();
            return new BidResult.Rejected("bulkhead");
        }
        long start = System.nanoTime();
        Outcome outcome = null;
        try {
            outcome = exchange(request, deadline, sample);
            return outcome.result();
        } finally {
            concurrency.release();
            if (outcome != null && outcome.countable()) {
                record(outcome.result(), System.nanoTime() - start);
            } else {
                circuitBreaker.releasePermission();
            }
        }
    }

    private static String tag(BidResult result) {
        return switch (result) {
            case BidResult.Bid bid -> "bid";
            case BidResult.NoBid noBid -> "no_bid";
            case BidResult.Timeout timeout -> "timeout";
            case BidResult.Failed failed -> "error";
            case BidResult.Invalid invalid -> "invalid";
            case BidResult.Rejected rejected -> rejected.reason();
        };
    }

    CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    int availablePermits() {
        return concurrency.availablePermits();
    }

    private void record(BidResult result, long elapsedNanos) {
        switch (result) {
            case BidResult.Rejected rejected -> circuitBreaker.releasePermission();
            case BidResult.Bid bid -> circuitBreaker.onSuccess(elapsedNanos, TimeUnit.NANOSECONDS);
            case BidResult.NoBid noBid -> circuitBreaker.onSuccess(elapsedNanos, TimeUnit.NANOSECONDS);
            case BidResult.Timeout timeout -> recordFailure(elapsedNanos, "timeout");
            case BidResult.Failed failed -> recordFailure(elapsedNanos, failed.reason());
            case BidResult.Invalid invalid -> recordFailure(elapsedNanos, invalid.reason());
        }
    }

    private void recordFailure(long elapsedNanos, String reason) {
        circuitBreaker.onError(elapsedNanos, TimeUnit.NANOSECONDS, new IllegalStateException(reason));
    }

    private Outcome exchange(BidRequest request, long deadline, InflightSample sample) {
        CappedBody body = new CappedBody(VastParser.MAX_BYTES);
        CompletableFuture<HttpResponse<byte[]>> future = null;
        try {
            long remaining = deadline - nanoTime();
            if (remaining <= 0) {
                return noTime();
            }
            BidRequest timed = new BidRequest(request.id(), request.imp(),
                    Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)), request.cur());
            HttpRequest httpRequest = HttpRequest.newBuilder(URI.create(properties.baseUrl() + "/mock-dsp/v1/bid"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(timed)))
                    .build();
            // 앱이 늦어 DSP가 답할 시간이 없는 호출은 보내지 않는다. 보내면 우리 지연이 DSP 실패로 쌓인다
            long left = deadline - nanoTime();
            if (left <= 0 || left < properties.minBudget().toNanos()) {
                return noTime();
            }
            // 여기부터가 실제 호출이다. 격리를 꺼도 비교할 수 있게 동시 호출 상한과 따로 센다
            sample.calls = inflight.incrementAndGet();
            future = http.sendAsync(httpRequest, handler(body));
            HttpResponse<byte[]> response = future.get(deadline - nanoTime(), TimeUnit.NANOSECONDS);
            // 응답이 와 있으면 get은 마감이 지났어도 값을 돌려준다
            if (expired(deadline)) {
                return counted(new BidResult.Timeout());
            }
            return counted(switch (response.statusCode()) {
                case 204 -> new BidResult.NoBid();
                case 200 -> readWithin(response.body(), request, deadline);
                default -> new BidResult.Failed("http_" + response.statusCode());
            });
        } catch (TimeoutException e) {
            cancel(future, body);
            return counted(new BidResult.Timeout());
        } catch (ExecutionException e) {
            return counted(body.tooLarge()
                    ? new BidResult.Invalid("body_too_large") : new BidResult.Failed("io"));
        } catch (InterruptedException e) {
            // 호출자가 중단한 것이지 DSP 장애가 아니다
            cancel(future, body);
            Thread.currentThread().interrupt();
            return new Outcome(new BidResult.Failed("interrupted"), false);
        } catch (RuntimeException e) {
            // DSP 쪽 문제가 광고 결정 전체를 실패시키지 않게 한다
            cancel(future, body);
            // 보내기 전의 실패는 DSP 상태와 무관하므로 서킷에 세지 않는다
            return new Outcome(new BidResult.Failed("client_error"), future != null);
        } finally {
            if (sample.calls > 0) {
                inflight.decrementAndGet();
                if (future == null) {
                    // 보내는 호출 자체가 실패했으면 실제로 나간 요청이 아니다
                    sample.calls = 0;
                }
            }
        }
    }

    /** 보내지 않았으므로 서킷 표본에 넣지 않는다. */
    private static Outcome noTime() {
        return new Outcome(new BidResult.Rejected("no_time"), false);
    }

    private static Outcome counted(BidResult result) {
        return new Outcome(result, true);
    }

    /** 해석과 검증까지 마감 안에 끝나야 결과를 쓴다. */
    private BidResult readWithin(byte[] bytes, BidRequest request, long deadline) {
        BidResult result = read(bytes, request, deadline);
        return expired(deadline) ? new BidResult.Timeout() : result;
    }

    private boolean expired(long deadline) {
        return deadline - nanoTime() <= 0;
    }

    private static void cancel(CompletableFuture<?> future, CappedBody body) {
        if (future != null) {
            future.cancel(true);
        }
        body.abort();
    }

    /** 200만 본문을 읽는다. 그 밖의 본문은 필요 없으므로 받지 않고 끊는다. */
    private static BodyHandler<byte[]> handler(CappedBody body) {
        return info -> {
            if (info.statusCode() == 200) {
                return body;
            }
            if (info.statusCode() == 204) {
                return HttpResponse.BodySubscribers.replacing(new byte[0]);
            }
            CappedBody discard = new CappedBody(0);
            discard.skip();
            return discard;
        };
    }

    private BidResult read(byte[] bytes, BidRequest request, long deadline) {
        JsonNode root;
        try {
            root = json.readTree(bytes);
        } catch (JacksonException e) {
            return new BidResult.Invalid("json");
        }
        if (!root.isObject() || !text(root, "id").equals(request.id())) {
            return new BidResult.Invalid("response_id");
        }
        JsonNode seats = root.path("seatbid");
        if (seats.isMissingNode() || seats.isNull()) {
            return new BidResult.NoBid();
        }
        if (!seats.isArray()) {
            return new BidResult.Invalid("seatbid");
        }
        List<JsonNode> bids = new ArrayList<>();
        String invalidReason = null;
        for (JsonNode seat : seats) {
            if (seat.path("bid").isArray()) {
                seat.path("bid").forEach(bids::add);
            } else {
                invalidReason = "seatbid";
            }
        }
        if (bids.isEmpty()) {
            return invalidReason == null ? new BidResult.NoBid() : new BidResult.Invalid(invalidReason);
        }
        if (bids.size() > MAX_BIDS) {
            return new BidResult.Invalid("too_many_bids");
        }
        // OpenRTB에서 cur가 없으면 USD이므로 KRW를 명시해야 한다
        if (!text(root, "cur").equals(CURRENCY)) {
            return new BidResult.Invalid("currency");
        }

        Map<String, Imp> imps = request.imp().stream().collect(Collectors.toMap(Imp::id, Function.identity()));
        List<ValidBid> valid = new ArrayList<>();
        for (JsonNode bid : bids) {
            if (expired(deadline)) {
                return new BidResult.Timeout();
            }
            try {
                valid.add(validate(bid, imps));
            } catch (InvalidVastException e) {
                invalidReason = e.getMessage();
            }
        }
        return valid.isEmpty() ? new BidResult.Invalid(invalidReason) : new BidResult.Bid(select(valid, request));
    }

    private ValidBid validate(JsonNode bid, Map<String, Imp> imps) {
        Imp imp = imps.get(text(bid, "impid"));
        if (imp == null) {
            throw new InvalidVastException("impid");
        }
        String crid = text(bid, "crid");
        if (!ID.matcher(crid).matches()) {
            throw new InvalidVastException("crid");
        }
        JsonNode price = bid.path("price");
        if (!price.isNumber()) {
            throw new InvalidVastException("price");
        }
        BigDecimal amount = price.decimalValue();
        if (amount.signum() <= 0 || amount.compareTo(MAX_PRICE_KRW) > 0 || amount.stripTrailingZeros().scale() > 0) {
            throw new InvalidVastException("price");
        }
        JsonNode dur = bid.path("dur");
        if (!dur.isIntegralNumber() || !dur.canConvertToInt()
                || dur.intValue() <= 0 || dur.intValue() > imp.video().maxduration()) {
            throw new InvalidVastException("dur");
        }
        Vast vast = vastParser.parse(text(bid, "adm"));
        if (vast.durationSec() != dur.intValue()) {
            throw new InvalidVastException("dur_mismatch");
        }
        return new ValidBid(imp.id(), amount.longValueExact(), crid, vast.durationSec(), vast.mediaRef());
    }

    /** 가격 내림차순(같으면 crid 오름차순)으로, imp와 crid가 겹치지 않고 남은 시간에 들어가는 광고를 고른다. */
    private List<ExternalAd> select(List<ValidBid> bids, BidRequest request) {
        // 모든 imp의 maxduration은 남은 시간으로 같다
        int remaining = request.imp().getFirst().video().maxduration();
        Set<String> usedImps = new HashSet<>();
        Set<String> usedCreatives = new HashSet<>();
        List<ExternalAd> selected = new ArrayList<>();
        for (ValidBid bid : bids.stream()
                .sorted(Comparator.comparingLong(ValidBid::price).reversed().thenComparing(ValidBid::crid))
                .toList()) {
            if (bid.durationSec() > remaining || usedImps.contains(bid.impId()) || usedCreatives.contains(bid.crid())) {
                continue;
            }
            usedImps.add(bid.impId());
            usedCreatives.add(bid.crid());
            remaining -= bid.durationSec();
            selected.add(new ExternalAd(
                    properties.buyerId(), bid.crid(), bid.price(), bid.durationSec(), bid.mediaRef()));
        }
        return List.copyOf(selected);
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? value.stringValue() : "";
    }

    /** 상한을 넘는 순간 구독을 끊는 본문 수신기. */
    private static final class CappedBody implements BodySubscriber<byte[]> {

        private final int limit;
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private final ByteArrayOutputStream received = new ByteArrayOutputStream();
        private volatile Flow.Subscription subscription;
        private volatile boolean aborted;
        private volatile boolean tooLarge;

        CappedBody(int limit) {
            this.limit = limit;
        }

        /** 본문을 받지 않는다. */
        void skip() {
            aborted = true;
            result.complete(new byte[0]);
        }

        void abort() {
            aborted = true;
            Flow.Subscription current = subscription;
            if (current != null) {
                current.cancel();
            }
        }

        boolean tooLarge() {
            return tooLarge;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return result;
        }

        @Override
        public void onSubscribe(Flow.Subscription newSubscription) {
            subscription = newSubscription;
            if (aborted) {
                newSubscription.cancel();
            } else {
                newSubscription.request(Long.MAX_VALUE);
            }
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (result.isDone()) {
                    return;
                }
                if (received.size() + buffer.remaining() > limit) {
                    tooLarge = true;
                    abort();
                    result.completeExceptionally(new IllegalStateException("본문 상한 초과"));
                    return;
                }
                byte[] chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                received.writeBytes(chunk);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            result.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            result.complete(received.toByteArray());
        }
    }
}
