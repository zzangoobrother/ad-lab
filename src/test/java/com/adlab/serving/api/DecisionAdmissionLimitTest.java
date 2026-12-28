package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.serving.application.DecisionAdmission;
import com.adlab.shared.Deadline;
import com.adlab.support.IntegrationTest;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.serving.db-concurrency=1", "adlab.serving.budget=500ms"})
class DecisionAdmissionLimitTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    DecisionAdmission admission;

    @Autowired
    JdbcClient jdbc;

    @Test
    @DisplayName("DB 구간에 자리가 없으면 예산만큼만 기다리고 503이다")
    void unavailableWithinBudget() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> holder = CompletableFuture.runAsync(() ->
                admission.run(Deadline.after(Duration.ofSeconds(30)), () -> {
                    held.countDown();
                    try {
                        return release.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }));
        try {
            assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
            long started = System.nanoTime();

            Response response = send(mvc, request("b1"));

            assertThat((System.nanoTime() - started) / 1_000_000).isBetween(450L, 1_500L);
            assertThat(response.status()).as(response.text()).isEqualTo(503);
            assertThat(response.string("code")).isEqualTo("DECISION_UNAVAILABLE");
            assertThat(jdbc.sql("SELECT count(*) FROM ad_decision").query(Long.class).single()).isZero();
        } finally {
            release.countDown();
            holder.get(5, TimeUnit.SECONDS);
        }
    }
}
