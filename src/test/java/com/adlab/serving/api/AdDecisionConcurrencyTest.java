package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;

@IntegrationTest
@AutoConfigureMockMvc
class AdDecisionConcurrencyTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void setUp() {
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
    }

    @Test
    @DisplayName("같은 요청 20개를 동시에 보내면 결정은 하나이고 모두 같은 impressionId를 받는다")
    void sameRequestConcurrently() throws Exception {
        List<Response> responses = concurrently(IntStream.range(0, 20).mapToObj(i -> request("b1")).toList());

        assertThat(responses).extracting(Response::status).containsOnly(200);
        assertThat(responses).extracting(Response::text).containsOnly(responses.getFirst().text());
        assertThat(count("ad_decision")).isOne();
        assertThat(count("served_ad")).isOne();
    }

    @Test
    @DisplayName("같은 키의 다른 요청이 동시에 오면 하나만 저장되고 나머지 내용은 409다")
    void differentRequestsConcurrently() throws Exception {
        List<Map<String, Object>> bodies = IntStream.range(0, 20).mapToObj(i -> {
            Map<String, Object> body = request("b1");
            body.put("viewerKey", "viewer-" + (i % 2));
            return body;
        }).toList();

        List<Response> responses = concurrently(bodies);

        assertThat(responses).filteredOn(r -> r.status() == 200).hasSize(10)
                .extracting(Response::text).containsOnly(
                        responses.stream().filter(r -> r.status() == 200).findFirst().orElseThrow().text());
        assertThat(responses).filteredOn(r -> r.status() == 409).hasSize(10);
        assertThat(count("ad_decision")).isOne();
        assertThat(count("served_ad")).isOne();
    }

    private List<Response> concurrently(List<Map<String, Object>> bodies) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(bodies.size())) {
            List<Future<Response>> futures = new ArrayList<>();
            for (Map<String, Object> body : bodies) {
                futures.add(executor.submit(() -> {
                    start.await();
                    return send(mvc, body);
                }));
            }
            start.countDown();
            List<Response> responses = new ArrayList<>();
            for (Future<Response> future : futures) {
                responses.add(future.get());
            }
            return responses;
        }
    }

    private long count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single();
    }
}
