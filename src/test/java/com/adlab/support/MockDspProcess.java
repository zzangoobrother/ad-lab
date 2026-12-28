package com.adlab.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** 빌드한 mock-dsp jar를 빈 포트의 별도 프로세스로 띄운다. 자신이 띄운 프로세스만 종료한다. */
public final class MockDspProcess implements AutoCloseable {

    private static final Pattern STARTED = Pattern.compile("Tomcat started on port (\\d+)");

    private final HttpClient http = HttpClient.newHttpClient();
    private final Process process;
    private final Thread shutdownHook;
    private final String baseUrl;

    private MockDspProcess(Process process, Thread shutdownHook, String baseUrl) {
        this.process = process;
        this.shutdownHook = shutdownHook;
        this.baseUrl = baseUrl;
    }

    public static MockDspProcess start() {
        String jar = System.getProperty("mock.dsp.jar");
        if (jar == null) {
            throw new IllegalStateException("시스템 속성 mock.dsp.jar가 없다. Gradle의 :test로 실행한다");
        }
        try {
            Path log = Files.createTempFile("mock-dsp", ".log");
            log.toFile().deleteOnExit();
            Process process = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-jar", jar, "--server.port=0", "--server.address=127.0.0.1")
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile())
                    .start();
            // 테스트 JVM이 중간에 끝나도 프로세스가 남지 않게 한다
            Thread hook = new Thread(process::destroyForcibly);
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                return new MockDspProcess(process, hook, "http://127.0.0.1:" + awaitPort(process, log));
            } catch (IOException | RuntimeException e) {
                // 돌려주지 못하면 닫을 사람이 없으므로 여기서 정리한다
                process.destroyForcibly();
                Runtime.getRuntime().removeShutdownHook(hook);
                throw e;
            }
        } catch (IOException e) {
            throw new IllegalStateException("mock-dsp를 띄울 수 없다", e);
        }
    }

    private static int awaitPort(Process process, Path log) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline && process.isAlive()) {
            Matcher started = STARTED.matcher(Files.readString(log));
            if (started.find()) {
                return Integer.parseInt(started.group(1));
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new IllegalStateException("mock-dsp가 뜨지 않았다:\n" + Files.readString(log));
    }

    public String baseUrl() {
        return baseUrl;
    }

    public void fault(String mode, long delayMs) {
        send("PUT", "/mock-dsp/v1/fault", "{\"mode\":\"%s\",\"delayMs\":%d}".formatted(mode, delayMs));
    }

    public void resetStats() {
        send("DELETE", "/mock-dsp/v1/stats", null);
    }

    public long bidRequests() {
        String body = send("GET", "/mock-dsp/v1/stats", null);
        return Long.parseLong(body.replaceAll("\\D", ""));
    }

    private String send(String method, String path, String body) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .build();
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 300) {
                throw new IllegalStateException("mock-dsp " + path + " " + response.statusCode());
            }
            return response.body();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        process.destroy();
        try {
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
        Runtime.getRuntime().removeShutdownHook(shutdownHook);
        http.close();
    }
}
