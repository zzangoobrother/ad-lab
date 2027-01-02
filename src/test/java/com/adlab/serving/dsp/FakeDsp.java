package com.adlab.serving.dsp;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** 테스트 안에서 띄우는 가짜 DSP. 응답 방식은 테스트가 handler로 바꾼다. */
final class FakeDsp implements AutoCloseable {

    final AtomicInteger calls = new AtomicInteger();
    volatile HttpHandler handler = exchange -> respond(exchange, 204, "");
    volatile String lastRequest;

    private final HttpServer server;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    FakeDsp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            calls.incrementAndGet();
            lastRequest = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            handler.handle(exchange);
        });
        server.start();
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    DspProperties properties(int maxConcurrent, boolean isolation, Duration openState) {
        return new DspProperties(baseUrl(), "mock-dsp", List.of("media.example"), maxConcurrent, isolation,
                Duration.ofMillis(80), Duration.ofMillis(85), Duration.ZERO, openState);
    }

    static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) {
            exchange.getResponseBody().write(bytes);
        }
        exchange.close();
    }

    /** 헤더를 보낸 뒤 조금씩 흘려보낸다. 상대가 연결을 끊으면 cancelled를 연다. */
    static HttpHandler drip(CountDownLatch cancelled) {
        return exchange -> {
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream out = exchange.getResponseBody()) {
                for (int i = 0; i < 100; i++) {
                    out.write(' ');
                    out.flush();
                    Thread.sleep(30);
                }
            } catch (IOException e) {
                cancelled.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
    }

    static String response(String... bids) {
        return "{\"id\":\"req-1\",\"cur\":\"KRW\",\"seatbid\":[{\"bid\":[" + String.join(",", bids) + "]}]}";
    }

    static String bid(String impid, String crid, long price, int dur) {
        String adm = VastParserTest.vast("00:00:%02d".formatted(dur), "https://media.example/" + crid + ".mp4");
        return "{\"id\":\"b\",\"impid\":\"%s\",\"price\":%d,\"crid\":\"%s\",\"dur\":%d,\"adm\":\"%s\"}"
                .formatted(impid, price, crid, dur, adm.replace("\"", "\\\""));
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
