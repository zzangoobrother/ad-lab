package com.adlab.tracking.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.support.IntegrationTest;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/** 본문을 끝까지 보내지 않는 chunked 요청으로, 서버가 어디까지 기다리는지 본다. */
@IntegrationTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BodyLimitServerTest {

    @LocalServerPort
    int port;

    @Test
    @DisplayName("Content-Length 없이 8KiB를 넘으면 본문이 끝나기를 기다리지 않고 413이다")
    void stopsReadingChunkedBody() throws IOException {
        for (String path : new String[] {"/v1/ad-events", "/v1/ad-decisions"}) {
            assertThat(statusOfUnfinished(path, "test-player-token", "application/json", 9_000)).as(path).contains("413");
        }
    }

    @Test
    @DisplayName("인증에 실패하면 본문을 기다리지 않고 401이다")
    void rejectsWithoutReadingBody() throws IOException {
        for (String path : new String[] {"/v1/ad-events", "/v1/ad-decisions"}) {
            assertThat(statusOfUnfinished(path, "wrong", "application/json", 0)).as(path).contains("401");
        }
    }

    @Test
    @DisplayName("multipart 요청도 본문을 기다리지 않고 인증 실패는 401, 인증 뒤에는 415다")
    void neverParsesMultipart() throws IOException {
        for (String path : new String[] {"/v1/ad-events", "/v1/ad-decisions"}) {
            String multipart = "multipart/form-data; boundary=x";
            assertThat(statusOfUnfinished(path, "wrong", multipart, 9_000)).as(path).contains("401");
            assertThat(statusOfUnfinished(path, "test-player-token", multipart, 9_000)).as(path).contains("415");
        }
    }

    // 마지막 chunk를 보내지 않으므로, 서버가 본문을 끝까지 읽으려 하면 시간 초과가 난다
    private String statusOfUnfinished(String path, String token, String contentType, int bytes) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5_000);
            OutputStream out = socket.getOutputStream();
            out.write(("POST " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Type: " + contentType + "\r\n"
                    + "X-Client-Token: " + token + "\r\nTransfer-Encoding: chunked\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
            if (bytes > 0) {
                out.write((Integer.toHexString(bytes) + "\r\n" + " ".repeat(bytes) + "\r\n")
                        .getBytes(StandardCharsets.US_ASCII));
            }
            out.flush();
            return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))
                    .readLine();
        }
    }
}
