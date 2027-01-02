package com.adlab.serving.dsp;

import static com.adlab.serving.dsp.FakeDsp.bid;
import static com.adlab.serving.dsp.FakeDsp.respond;
import static com.adlab.serving.dsp.FakeDsp.response;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.application.ExternalAd;
import com.adlab.serving.dsp.OpenRtbMessages.BidRequest;
import com.adlab.serving.dsp.OpenRtbMessages.Imp;
import com.adlab.serving.dsp.OpenRtbMessages.Video;
import io.github.resilience4j.circuitbreaker.CircuitBreaker.State;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DspClientTest {

    private static final Duration LONG = Duration.ofSeconds(5);
    private static final Duration SHORT = Duration.ofMillis(80);
    private static final Duration MIN_BUDGET = Duration.ofMillis(50);

    private FakeDsp dsp;
    private DspClient client;

    @BeforeEach
    void start() throws IOException {
        dsp = new FakeDsp();
        client = client(40, true, Duration.ofSeconds(5));
    }

    @AfterEach
    void stop() {
        dsp.close();
    }

    @Test
    @DisplayName("정상 입찰은 광고로 바꾸고, 요청에는 KRW와 imp를 담는다")
    void bids() {
        answer(200, response(bid("1", "cr-1", 8000, 30)));
        // 시계를 멈춰 tmax를 고정한다
        client = new DspClient(dsp.properties(40, true, LONG), () -> 0L);

        assertThat(call()).isEqualTo(new BidResult.Bid(List.of(
                new ExternalAd("mock-dsp", "cr-1", 8000, 30, "https://media.example/cr-1.mp4"))));
        assertThat(dsp.lastRequest).contains("\"id\":\"req-1\"", "\"cur\":[\"KRW\"]", "\"bidfloorcur\":\"KRW\"",
                "\"mimes\":[\"video/mp4\"]", "\"maxduration\":60", "\"tmax\":5000");
    }

    @Test
    @DisplayName("204, 빈 seatbid, seatbid 없음, 빈 bid는 NoBid")
    void noBid() {
        for (String body : List.of("{\"id\":\"req-1\",\"seatbid\":[]}", "{\"id\":\"req-1\"}", response())) {
            answer(200, body);
            assertThat(call()).as(body).isEqualTo(new BidResult.NoBid());
        }
        answer(204, "");
        assertThat(call()).isEqualTo(new BidResult.NoBid());
    }

    @Test
    @DisplayName("4xx, 5xx, 리다이렉트는 Failed이고 리다이렉트를 따라가지 않는다")
    void httpFailures() {
        for (int status : new int[] {400, 500, 503, 302, 201}) {
            dsp.handler = exchange -> {
                exchange.getResponseHeaders().add("Location", "/elsewhere");
                respond(exchange, status, "x");
            };
            assertThat(call()).isEqualTo(new BidResult.Failed("http_" + status));
        }
        assertThat(dsp.calls).hasValue(5);
    }

    @Test
    @DisplayName("연결할 수 없으면 Failed")
    void connectFailure() throws IOException {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        DspClient refused = new DspClient(properties("http://127.0.0.1:" + port, 1));

        assertThat(refused.bid(request(), LONG)).isInstanceOf(BidResult.Failed.class);
        assertThat(refused.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("요청을 만들 수 없어도 예외를 던지지 않고 허가가 새지 않는다")
    void brokenBaseUrl() {
        DspClient broken = new DspClient(properties("ftp://nowhere", 1));

        assertThat(broken.bid(request(), LONG)).isInstanceOf(BidResult.Failed.class);
        assertThat(broken.availablePermits()).isEqualTo(1);
        // 보내지 못한 것은 DSP 장애가 아니다
        assertThat(broken.circuitBreaker().getMetrics().getNumberOfBufferedCalls()).isZero();
    }

    @Test
    @DisplayName("응답이 500ms 늦으면 예산 80ms에서 끊어 150ms 안에 Timeout")
    void delayTimesOut() {
        warmUp();
        dsp.handler = exchange -> {
            sleep(500);
            respond(exchange, 204, "");
        };
        long start = System.nanoTime();

        assertThat(client.bid(request(), SHORT)).isEqualTo(new BidResult.Timeout());

        assertThat(elapsedMs(start)).isBetween(75L, 150L);
        assertThat(client.availablePermits()).isEqualTo(40);
    }

    @Test
    @DisplayName("헤더만 보내고 본문을 흘려보내도 예산 안에 Timeout이고 요청을 취소한다")
    void dripTimesOutAndCancels() throws InterruptedException {
        warmUp();
        CountDownLatch cancelled = new CountDownLatch(1);
        dsp.handler = FakeDsp.drip(cancelled);
        long start = System.nanoTime();

        assertThat(client.bid(request(), SHORT)).isEqualTo(new BidResult.Timeout());

        assertThat(elapsedMs(start)).isLessThan(150);
        assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(client.availablePermits()).isEqualTo(40);
    }

    @Test
    @DisplayName("본문이 64KiB를 넘는 순간 나머지를 기다리지 않고 Invalid")
    void oversizeStopsEarly() {
        CountDownLatch release = new CountDownLatch(1);
        dsp.handler = exchange -> {
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(" ".repeat(65 * 1024).getBytes());
            out.flush();
            await(release);
            exchange.close();
        };
        long start = System.nanoTime();

        BidResult result = client.bid(request(), LONG);
        release.countDown();

        assertThat(result).isEqualTo(new BidResult.Invalid("body_too_large"));
        assertThat(elapsedMs(start)).isLessThan(2000);
    }

    @Test
    @DisplayName("본문이 정확히 64KiB면 읽는다")
    void exactLimit() {
        String body = response(bid("1", "cr-1", 8000, 30));
        answer(200, body + " ".repeat(64 * 1024 - body.getBytes().length));

        assertThat(call()).isInstanceOf(BidResult.Bid.class);
    }

    @Test
    @DisplayName("응답 전체가 규격을 벗어나면 Invalid")
    void invalidEnvelope() {
        String ok = response(bid("1", "cr-1", 8000, 30));
        for (String body : List.of(
                "", "not json", "[]", ok + "x",
                ok.replace("\"cur\":\"KRW\"", "\"cur\":\"USD\""),
                ok.replace("\"cur\":\"KRW\",", ""),
                ok.replace("\"id\":\"req-1\"", "\"id\":\"other\""),
                "{\"id\":\"req-1\",\"cur\":\"KRW\",\"seatbid\":{}}",
                "{\"id\":\"req-1\",\"cur\":\"KRW\",\"seatbid\":[{}]}")) {
            answer(200, body);
            assertThat(client(40, false, LONG).bid(request(), LONG)).as(body).isInstanceOf(BidResult.Invalid.class);
        }
    }

    @Test
    @DisplayName("규격에 안 맞는 입찰은 그 입찰만 버리고, 남는 것이 없으면 Invalid")
    void invalidBids() {
        String ok = bid("1", "cr-1", 8000, 30);
        List<String> broken = List.of(
                bid("9", "cr-2", 9000, 30),
                ok.replace("8000", "8000.5"),
                ok.replace("8000", "8000.0000000000000001"),
                ok.replace("8000", "0"),
                ok.replace("8000", "\"9000\""),
                ok.replace("8000", "1e30"),
                bid("1", "cr-2", 9000, 59).replace("\"dur\":59", "\"dur\":61"),
                ok.replace("\"dur\":30", "\"dur\":15"),
                ok.replace("\"dur\":30", "\"dur\":30.5"),
                bid("1", "bad crid", 9000, 30),
                bid("1", "c".repeat(65), 9000, 30),
                ok.replace("media.example", "evil.example"),
                ok.replace("</VAST>", ""),
                ok.replace("\"adm\"", "\"nurl\""),
                "null");
        for (String invalid : broken) {
            answer(200, response(invalid));
            assertThat(client(40, false, LONG).bid(request(), LONG)).as(invalid).isInstanceOf(BidResult.Invalid.class);

            answer(200, response(invalid, bid("2", "good", 100, 30)));
            assertThat(crids(client(40, false, LONG).bid(request(), LONG))).as(invalid).containsExactly("good");
        }
    }

    @Test
    @DisplayName("남은 시간보다 긴 광고는 버린다")
    void tooLong() {
        answer(200, response(bid("1", "cr-1", 8000, 30)));

        assertThat(client.bid(request(29, "1"), LONG)).isInstanceOf(BidResult.Invalid.class);
    }

    @Test
    @DisplayName("가격 내림차순, 같으면 crid 오름차순으로 고른다")
    void ordering() {
        answer(200, response(bid("1", "c", 100, 15), bid("2", "b", 200, 15), bid("3", "a", 100, 15)));

        assertThat(crids(client.bid(request(60, "1", "2", "3"), LONG))).containsExactly("b", "a", "c");
    }

    @Test
    @DisplayName("같은 crid와 같은 imp는 한 번만 쓰고, 길이 합이 남은 시간을 넘지 않는다")
    void deduplicatesAndFits() {
        answer(200, response(
                bid("1", "a", 500, 40), bid("2", "a", 400, 15), bid("1", "b", 300, 15),
                bid("2", "c", 200, 30), bid("3", "d", 100, 20)));

        assertThat(crids(client.bid(request(60, "1", "2", "3"), LONG))).containsExactly("a", "d");
    }

    @Test
    @DisplayName("실패가 200번 쌓이면 서킷이 열려 Rejected이고 DSP를 부르지 않는다")
    void opensCircuit() {
        answer(500, "");
        IntStream.range(0, 200).forEach(i -> assertThat(call()).isInstanceOf(BidResult.Failed.class));

        assertThat(call()).isEqualTo(new BidResult.Rejected("circuit_open"));
        assertThat(dsp.calls).hasValue(200);
        assertThat(client.availablePermits()).isEqualTo(40);
    }

    @Test
    @DisplayName("Timeout과 Invalid도 서킷에 실패로 센다")
    void countsTimeoutAndInvalid() {
        warmUp();
        // 워밍업 성공이 표본에 섞이지 않게 비운다
        client.circuitBreaker().reset();
        IntStream.range(0, 100).forEach(i -> assertThat(call()).isEqualTo(new BidResult.NoBid()));
        answer(200, "broken");
        IntStream.range(0, 50).forEach(i -> assertThat(call()).isInstanceOf(BidResult.Invalid.class));
        dsp.handler = exchange -> {
            sleep(300);
            respond(exchange, 204, "");
        };
        IntStream.range(0, 49).forEach(i -> assertThat(client.bid(request(), Duration.ofMillis(20)))
                .isEqualTo(new BidResult.Timeout()));

        // 성공 100건과 실패 99건이라 아직 판단하지 않는다
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.CLOSED);

        assertThat(client.bid(request(), Duration.ofMillis(20))).isEqualTo(new BidResult.Timeout());

        // 200건째에 실패율이 정확히 50%가 된다
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.OPEN);
    }

    @Test
    @DisplayName("NoBid만 50번이면 서킷이 닫혀 있다")
    void noBidKeepsClosed() {
        IntStream.range(0, 50).forEach(i -> assertThat(call()).isEqualTo(new BidResult.NoBid()));

        assertThat(client.circuitBreaker().getState()).isEqualTo(State.CLOSED);
        assertThat(client.circuitBreaker().getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(50);
        assertThat(client.availablePermits()).isEqualTo(40);
    }

    @Test
    @DisplayName("동시 호출 상한을 넘으면 Rejected(bulkhead)이고 서킷에 세지 않는다")
    void bulkhead() throws Exception {
        client = client(1, true, LONG);
        CountDownLatch release = hold();
        var held = CompletableFuture.supplyAsync(this::call);
        awaitCalls(1);

        IntStream.range(0, 30).forEach(i -> assertThat(call()).isEqualTo(new BidResult.Rejected("bulkhead")));
        release.countDown();

        assertThat(held.get(5, TimeUnit.SECONDS)).isEqualTo(new BidResult.NoBid());
        assertThat(client.circuitBreaker().getMetrics().getNumberOfBufferedCalls()).isEqualTo(1);
        assertThat(client.availablePermits()).isEqualTo(1);
        assertThat(dsp.calls).hasValue(1);
    }

    @Test
    @DisplayName("half-open에서 상한으로 거절해도 서킷 허가를 반납해 다시 닫힐 수 있다")
    void halfOpenPermitsDoNotLeak() throws Exception {
        client = client(1, true, Duration.ofMillis(100));
        answer(500, "");
        IntStream.range(0, 200).forEach(i -> call());
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.OPEN);
        Thread.sleep(150);
        CountDownLatch release = hold();
        var held = CompletableFuture.supplyAsync(this::call);
        awaitCalls(201);

        IntStream.range(0, 10).forEach(i -> assertThat(call()).isEqualTo(new BidResult.Rejected("bulkhead")));
        release.countDown();
        assertThat(held.get(5, TimeUnit.SECONDS)).isEqualTo(new BidResult.NoBid());

        assertThat(call()).isEqualTo(new BidResult.NoBid());
        assertThat(call()).isEqualTo(new BidResult.NoBid());
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.CLOSED);
        assertThat(client.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("격리를 끄면 상한과 서킷 없이 부르고 시간 예산은 유지한다")
    void isolationDisabled() throws Exception {
        client = client(1, false, LONG);
        answer(500, "");
        // 서킷이 판단하는 200건을 넘겨야 격리를 끈 것과 아직 판단하지 않은 것이 구분된다
        IntStream.range(0, 201).forEach(i -> assertThat(call()).isInstanceOf(BidResult.Failed.class));
        CountDownLatch release = hold();
        var first = CompletableFuture.supplyAsync(this::call);
        var second = CompletableFuture.supplyAsync(this::call);
        awaitCalls(203);

        assertThat(client.bid(request(), SHORT)).isEqualTo(new BidResult.Timeout());
        release.countDown();

        assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(new BidResult.NoBid());
        assertThat(second.get(5, TimeUnit.SECONDS)).isEqualTo(new BidResult.NoBid());
    }

    @Test
    @DisplayName("본문은 예산 안에 왔어도 검증 중에 예산이 끝나면 Timeout이고 일부 결과를 돌려주지 않는다")
    void deadlineCoversValidation() {
        FakeClock clock = new FakeClock();
        client = new DspClient(dsp.properties(40, true, LONG), clock);
        for (String body : List.of(
                response(bid("1", "a", 200, 15)),
                response(bid("1", "a", 200, 15), bid("2", "b", 100, 15)))) {
            clock.reset();
            dsp.handler = exchange -> {
                // 호출 스레드가 응답 대기에 들어간 뒤, 응답 직후와 첫 입찰 확인만 통과할 시각에 본문을 완성한다.
                // 입찰이 1건이면 해석 뒤의 마지막 확인에서, 2건이면 두 번째 입찰 앞에서 마감이 된다
                sleep(100);
                clock.set(LONG.toNanos() - 2, 1);
                respond(exchange, 200, body);
            };

            assertThat(client.bid(request(), LONG)).as(body).isEqualTo(new BidResult.Timeout());
        }
        assertThat(client.circuitBreaker().getMetrics().getNumberOfFailedCalls()).isEqualTo(2);
        assertThat(client.availablePermits()).isEqualTo(40);
    }

    @Test
    @DisplayName("입찰은 10건까지 받고 11건이면 Invalid")
    void limitsBidCount() {
        String[] bids = IntStream.rangeClosed(1, 11)
                .mapToObj(i -> bid("1", "cr-" + i, 100, 15))
                .toArray(String[]::new);
        answer(200, response(java.util.Arrays.copyOf(bids, 10)));
        assertThat(call()).isInstanceOf(BidResult.Bid.class);

        answer(200, response(bids));
        assertThat(call()).isEqualTo(new BidResult.Invalid("too_many_bids"));
    }

    @Test
    @DisplayName("보내기 전에 예산이 끝나면 보내지 않고 서킷에 세지 않으며 half-open 허가를 반납한다")
    void expiredBeforeSend() throws Exception {
        FakeClock clock = new FakeClock();
        client = new DspClient(dsp.properties(1, true, Duration.ofMillis(100)), clock);
        openThenHalfOpen();
        int sent = dsp.calls.get();
        // 마감을 정한 다음 읽는 시각이 이미 마감이다
        clock.set(0, LONG.toNanos());

        IntStream.range(0, 5).forEach(i -> assertThat(call()).isEqualTo(new BidResult.Rejected("no_time")));

        assertThat(dsp.calls).hasValue(sent);
        assertHalfOpenWithoutSamples();
        assertThat(client.availablePermits()).isEqualTo(1);
        clock.reset();
        assertRecovers();
    }

    @Test
    @DisplayName("요청을 만드는 동안 예산이 끝나도 보내지 않고 서킷에 세지 않는다")
    void expiredWhilePreparing() {
        FakeClock clock = new FakeClock();
        client = new DspClient(dsp.properties(1, true, LONG), clock);
        // 마감을 정할 때 0, 준비 전 확인에서 절반, 보내기 직전에 마감이 된다
        clock.set(0, LONG.toNanos() / 2);

        assertThat(call()).isEqualTo(new BidResult.Rejected("no_time"));

        assertThat(dsp.calls).hasValue(0);
        assertThat(client.circuitBreaker().getMetrics().getNumberOfBufferedCalls()).isZero();
        assertThat(client.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("보내기 직전에 남은 시간이 최소 예산과 같으면 보낸다")
    void sendsAtExactMinimum() {
        FakeClock clock = new FakeClock();
        client = new DspClient(withMinBudget(true, Duration.ofSeconds(5)), clock);
        warmUp();
        int sent = dsp.calls.get();

        // 멈춘 시계라 보내기 직전의 남은 시간이 정확히 50ms다
        assertThat(client.bid(request(), MIN_BUDGET)).isEqualTo(new BidResult.NoBid());

        assertThat(dsp.calls).hasValue(sent + 1);
    }

    @Test
    @DisplayName("요청을 만드는 동안 남은 시간이 최소 예산보다 적어지면 보내지 않고, 서킷에 세지 않으며 half-open 허가를 반납한다")
    void skipsBelowMinimum() throws Exception {
        FakeClock clock = new FakeClock();
        client = new DspClient(withMinBudget(true, Duration.ofMillis(100)), clock);
        openThenHalfOpen();
        int sent = dsp.calls.get();

        IntStream.range(0, 5).forEach(i -> assertThat(callRunningShort(clock))
                .isEqualTo(new BidResult.Rejected("no_time")));

        assertThat(dsp.calls).hasValue(sent);
        assertHalfOpenWithoutSamples();
        assertThat(client.availablePermits()).isEqualTo(40);
        clock.reset();
        assertRecovers();
    }

    @Test
    @DisplayName("격리를 꺼도 남은 시간이 최소 예산보다 적으면 보내지 않는다")
    void skipsWithoutIsolation() {
        FakeClock clock = new FakeClock();
        client = new DspClient(withMinBudget(false, LONG), clock);

        assertThat(callRunningShort(clock)).isEqualTo(new BidResult.Rejected("no_time"));

        assertThat(dsp.calls).hasValue(0);
    }

    @Test
    @DisplayName("마감이 지난 뒤 확인한 204와 500도 Timeout이고 실패로 센다")
    void deadlineCoversEveryStatus() {
        FakeClock clock = new FakeClock();
        client = new DspClient(dsp.properties(1, true, LONG), clock);
        for (int status : new int[] {204, 500}) {
            clock.reset();
            dsp.handler = exchange -> {
                // 호출 스레드가 응답 대기에 들어간 뒤 마감을 넘긴다
                sleep(100);
                clock.set(LONG.toNanos() + 1, 0);
                respond(exchange, status, "");
            };

            assertThat(client.bid(request(), LONG)).as("status %d", status).isEqualTo(new BidResult.Timeout());
        }
        assertThat(client.circuitBreaker().getMetrics().getNumberOfFailedCalls()).isEqualTo(2);
    }

    @Test
    @DisplayName("인터럽트는 요청을 취소하고 상태를 복구하며 서킷 표본과 허가에 남지 않는다")
    void interrupt() throws Exception {
        client = client(1, true, Duration.ofMillis(100));
        openThenHalfOpen();

        for (int i = 0; i < 4; i++) {
            CountDownLatch cancelled = new CountDownLatch(1);
            dsp.handler = FakeDsp.drip(cancelled);
            int before = dsp.calls.get();
            var result = new CompletableFuture<BidResult>();
            var interrupted = new CompletableFuture<Boolean>();
            Thread caller = Thread.ofPlatform().start(() -> {
                result.complete(call());
                interrupted.complete(Thread.currentThread().isInterrupted());
            });
            awaitCalls(before + 1);
            caller.interrupt();

            assertThat(result.get(2, TimeUnit.SECONDS)).isEqualTo(new BidResult.Failed("interrupted"));
            assertThat(interrupted.get(2, TimeUnit.SECONDS)).isTrue();
            assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(client.availablePermits()).isEqualTo(1);
        }

        assertHalfOpenWithoutSamples();
        assertRecovers();
    }

    @Test
    @DisplayName("서킷 경계: 200건이 차야 판단하고, 실패율 50%에서 열린다")
    void circuitThreshold() {
        assertState(0, 199, State.CLOSED);
        assertState(0, 200, State.OPEN);
        assertState(101, 99, State.CLOSED);
        assertState(100, 100, State.OPEN);
    }

    @Test
    @DisplayName("서킷 경계: 최근 200건만 본다. 1,000 RPS에서 0.1초의 끊김(99건)으로는 열리지 않는다")
    void circuitSlidingWindow() {
        assertState(200, 99, State.CLOSED);
        assertState(200, 100, State.OPEN);
    }

    @Test
    @DisplayName("half-open에서 성공 1건과 실패 2건이면 다시 열린다")
    void halfOpenReopens() throws Exception {
        client = client(40, true, Duration.ofMillis(100));
        openThenHalfOpen();

        answer(204, "");
        call();
        answer(500, "");
        call();
        call();

        assertThat(client.circuitBreaker().getState()).isEqualTo(State.OPEN);
    }

    private void assertState(int successes, int failures, State expected) {
        client = client(40, true, LONG);
        answer(204, "");
        IntStream.range(0, successes).forEach(i -> call());
        answer(500, "");
        IntStream.range(0, failures).forEach(i -> call());
        assertThat(client.circuitBreaker().getState()).as("%d+%d", successes, failures).isEqualTo(expected);
    }

    /** 실패 200건으로 연 뒤 open 시간이 지나 다음 호출이 half-open이 되게 한다. */
    private void openThenHalfOpen() throws InterruptedException {
        answer(500, "");
        IntStream.range(0, 200).forEach(i -> call());
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.OPEN);
        Thread.sleep(150);
    }

    /** open에서 넘어온 뒤의 half-open 창에는 아무 결과도 기록되지 않았어야 한다. */
    private void assertHalfOpenWithoutSamples() {
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.HALF_OPEN);
        assertThat(client.circuitBreaker().getMetrics().getNumberOfBufferedCalls()).isZero();
    }

    private void assertRecovers() {
        answer(204, "");
        IntStream.range(0, 3).forEach(i -> assertThat(call()).isEqualTo(new BidResult.NoBid()));
        assertThat(client.circuitBreaker().getState()).isEqualTo(State.CLOSED);
    }

    /** 진입할 때는 80ms가 남고 보내기 직전에는 49ms가 남게 시계를 흘린다. */
    private BidResult callRunningShort(FakeClock clock) {
        // 시계를 읽는 순서는 마감 결정, 진입 확인, 보내기 직전 확인이고 읽을 때마다 31ms가 흐른다
        clock.set(0, Duration.ofMillis(31).toNanos());
        return client.bid(request(), Duration.ofMillis(111));
    }

    private DspProperties withMinBudget(boolean isolation, Duration openState) {
        return new DspProperties(dsp.baseUrl(), "mock-dsp", List.of("media.example"), 40, isolation,
                SHORT, Duration.ofMillis(85), MIN_BUDGET, openState);
    }

    private DspClient client(int maxConcurrent, boolean isolation, Duration openState) {
        return new DspClient(dsp.properties(maxConcurrent, isolation, openState));
    }

    private static DspProperties properties(String baseUrl, int maxConcurrent) {
        return new DspProperties(baseUrl, "mock-dsp", List.of("media.example"), maxConcurrent, true,
                SHORT, Duration.ofMillis(85), Duration.ZERO, LONG);
    }

    private void answer(int status, String body) {
        dsp.handler = exchange -> respond(exchange, status, body);
    }

    private CountDownLatch hold() {
        CountDownLatch release = new CountDownLatch(1);
        dsp.handler = exchange -> {
            await(release);
            respond(exchange, 204, "");
        };
        return release;
    }

    /** 첫 호출의 클래스 로딩 시간이 시간 예산 검증에 섞이지 않게 한다. */
    private void warmUp() {
        assertThat(call()).isEqualTo(new BidResult.NoBid());
    }

    private BidResult call() {
        return client.bid(request(), LONG);
    }

    private static BidRequest request() {
        return request(60, "1", "2");
    }

    private static BidRequest request(int remainingSec, String... impIds) {
        List<Imp> imps = java.util.Arrays.stream(impIds)
                .map(id -> new Imp(id, new Video(List.of("video/mp4"), 1, remainingSec), 0, "KRW"))
                .toList();
        return new BidRequest("req-1", imps, 5000, List.of("KRW"));
    }

    private static List<String> crids(BidResult result) {
        assertThat(result).isInstanceOf(BidResult.Bid.class);
        return ((BidResult.Bid) result).ads().stream().map(ExternalAd::creativeRef).toList();
    }

    private void awaitCalls(int count) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (dsp.calls.get() < count && System.nanoTime() < deadline) {
            sleep(5);
        }
        assertThat(dsp.calls.get()).isGreaterThanOrEqualTo(count);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
