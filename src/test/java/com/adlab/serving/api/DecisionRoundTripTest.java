package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import com.adlab.serving.api.DecisionRequests.Response;
import com.adlab.serving.application.ExternalAd;
import com.adlab.serving.application.ExternalBidder;
import com.adlab.serving.application.ExternalBids;
import com.adlab.serving.application.ExternalResult;
import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** 결정 1건이 DB에 다녀오는 횟수를 트랜잭션별로 센다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "adlab.serving.budget=2s")
class DecisionRoundTripTest {

    @TestConfiguration
    static class CountingConfig {

        @Bean
        static RoundTrips roundTrips() {
            return new RoundTrips();
        }
    }

    @MockitoBean
    ExternalBidder bidder;

    @Autowired
    RoundTrips roundTrips;

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Test
    @DisplayName("직접 광고 1개와 DSP 광고 1개의 결정은 조회 3번, 커밋 5번 이하로 다녀온다")
    void keepsRoundTripsPerTransaction() {
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");
        fixtures.campaign("cmp-a", 1, 10_000);
        fixtures.creative("cr-a", "cmp-a", 30);
        when(bidder.bid(any(), any())).thenReturn(new ExternalBids(
                List.of(new ExternalAd("buyer-1", "dsp-cr", 7_000, 30, "https://dsp.example/ad.mp4")),
                ExternalResult.BID));

        roundTrips.start();
        Response response = send(mvc, request("b1"));
        List<Integer> perTransaction = roundTrips.stop();

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.string("outcome")).isEqualTo("FILLED");
        assertThat(response.ads()).extracting(ad -> ad.get("source").asString()).containsExactly("DIRECT", "DSP");
        assertThat(perTransaction).hasSize(2);
        assertThat(perTransaction.get(0)).as("조회 트랜잭션 %s", perTransaction).isLessThanOrEqualTo(3);
        assertThat(perTransaction.get(1)).as("커밋 트랜잭션 %s", perTransaction).isLessThanOrEqualTo(5);
    }

    /** DataSource를 감싸 PreparedStatement의 실행 횟수를 커밋마다 끊어 센다. 요청을 보내는 스레드만 센다. */
    static class RoundTrips implements BeanPostProcessor {

        private final List<Integer> perTransaction = new ArrayList<>();
        private Thread counted;
        private int executions;

        synchronized void start() {
            perTransaction.clear();
            executions = 0;
            counted = Thread.currentThread();
        }

        synchronized List<Integer> stop() {
            counted = null;
            return List.copyOf(perTransaction);
        }

        private synchronized void executed() {
            if (Thread.currentThread() == counted) {
                executions++;
            }
        }

        private synchronized void committed() {
            if (Thread.currentThread() == counted) {
                perTransaction.add(executions);
                executions = 0;
            }
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
            if (!(bean instanceof DataSource dataSource)) {
                return bean;
            }
            return new DelegatingDataSource(dataSource) {
                @Override
                public Connection getConnection() throws SQLException {
                    return counting(super.getConnection());
                }
            };
        }

        private Connection counting(Connection connection) {
            return proxy(Connection.class, (proxy, method, args) -> {
                Object result = invoke(connection, method, args);
                if (method.getName().equals("commit")) {
                    committed();
                }
                if (result instanceof PreparedStatement statement && method.getName().equals("prepareStatement")) {
                    return counting(statement);
                }
                return result;
            });
        }

        private PreparedStatement counting(PreparedStatement statement) {
            return proxy(PreparedStatement.class, (proxy, method, args) -> {
                if (method.getName().startsWith("execute")) {
                    executed();
                }
                return invoke(statement, method, args);
            });
        }

        private static <T> T proxy(Class<T> type, InvocationHandler handler) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
        }

        private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }
}
