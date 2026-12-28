package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.support.SharedContainers;
import com.adlab.support.TcpProxy;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/** DB에 닿지 않을 때. 공유 컨테이너는 그대로 두고 중계기를 끊는다. 컨텍스트는 테스트마다 버린다. */
@SpringBootTest(properties = "adlab.roles=serving")
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DatabaseOutageTest {

    private static TcpProxy proxy;

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        var postgres = SharedContainers.postgres();
        // 컨텍스트를 새로 만들 때마다 중계기도 새로 연다
        registry.add("spring.datasource.url", () -> {
            proxy = new TcpProxy(postgres.getHost(), postgres.getMappedPort(5432));
            return "jdbc:postgresql://" + proxy.address() + "/" + postgres.getDatabaseName();
        });
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    MockMvc mvc;

    @Test
    @DisplayName("DB 연결이 거절되면 1초 안에 503이다")
    void refused() throws InterruptedException {
        warmUp();
        proxy.close();
        idle();

        assertUnavailableWithinOneSecond();
    }

    @Test
    @DisplayName("DB가 응답하지 않으면 쉬고 있던 연결로도 1초 안에 503이다")
    void stalled() throws InterruptedException {
        warmUp();
        proxy.stall();
        idle();

        try {
            assertUnavailableWithinOneSecond();
        } finally {
            proxy.close();
        }
    }

    // Hikari는 0.5초 안에 쓴 연결은 확인 없이 내주므로, 연결 대기까지 가도록 그보다 오래 쉬게 한다
    private static void idle() throws InterruptedException {
        Thread.sleep(700);
    }

    // 풀을 채우고 요청 처리 경로를 한 번 지나간다
    private void warmUp() {
        // 공유 DB에는 다른 테스트의 데이터가 남아 있을 수 있어 없는 지면으로 보낸다(행을 쓰지 않는다)
        IntStream.range(0, 3).forEach(i -> {
            Map<String, Object> body = request("warm-" + i);
            body.put("placementId", "outage-unknown");
            assertThat(send(mvc, body).status()).isEqualTo(400);
        });
    }

    private void assertUnavailableWithinOneSecond() {
        long started = System.nanoTime();

        Map<String, Object> body = request("outage");
        body.put("placementId", "outage-unknown");

        Response response = send(mvc, body);

        assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(1_000);
        assertThat(response.status()).as(response.text()).isEqualTo(503);
        assertThat(response.body().get("retryable").asBoolean()).isTrue();
    }
}
