package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.IntegrationTest;
import com.adlab.tracking.TrackingTestData;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositions.PartitionRange;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
@AutoConfigureMockMvc
@ExtendWith(OutputCaptureExtension.class)
@TestPropertySource(properties = {"adlab.ops.token=test-ops-token", "adlab.settlement.catch-up-timeout=1s",
        "adlab.settlement.lock-timeout=1s"})
class OpsSettlementApiTest {

    private static final String OPS = "test-ops-token";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final LocalDate D = LocalDate.parse("2027-01-05");
    private static final String SOURCE_LOG = "test-topic@id-1";
    private static final String FINALIZED = """
            {"businessDate":"2027-01-05","status":"FINALIZED","currency":"KRW",\
            "charges":{"count":3,"milliKrw":29997},"lateCharges":{"count":0,"milliKrw":0},\
            "adjustments":{"count":0,"milliKrw":0},"totalMilliKrw":29997,"totalKrw":30,"roundingMilliKrw":-3,\
            "unresolved":{"count":0,"estimatedMilliKrw":0,"unknownAmountCount":0},\
            "lostMessages":0,"replacedSourceLogs":[],"reviewNote":null,"finalizedAt":"2027-01-07T01:00:00Z"}""";

    @TestBean
    Clock clock;

    static Clock clock() {
        return Clock.fixed(Instant.parse("2027-01-07T01:00:00Z"), ZoneOffset.UTC);
    }

    @MockitoBean
    LogPositions logPositions;

    @Autowired
    MockMvc mvc;

    @Autowired
    EventProcessor processor;

    @Autowired
    DataSource dataSource;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void setUp() {
        positions(0);
    }

    @Test
    @DisplayName("확정 응답의 본문은 정해진 그대로이고 다시 불러도 바이트까지 같다")
    void finalizes() {
        threeCharges();

        Response first = ops(finalizeDay(D));
        Response second = ops(finalizeDay(D));
        Response view = ops(daily(D.toString()));

        assertThat(first.status()).as(first.text()).isEqualTo(200);
        assertThat(first.text()).isEqualTo(FINALIZED);
        assertThat(second.text()).isEqualTo(FINALIZED);
        assertThat(view.status()).isEqualTo(200);
        assertThat(view.text()).isEqualTo(FINALIZED);
    }

    @Test
    @DisplayName("D+2 전이면 409 TOO_EARLY이고 details에 마감할 수 있는 시각이 있다")
    void tooEarly() {
        Response response = ops(finalizeDay(D.plusDays(1)));

        assertHeld(response, "TOO_EARLY", false);
        assertThat(response.body().get("details").get("closableAt").asString()).isEqualTo("2027-01-07T15:00:00Z");
        assertThat(response.body().get("requestId").asString()).startsWith("req-");
    }

    @Test
    @DisplayName("순서가 아니면 409 OUT_OF_ORDER이고 먼저 마감할 날짜를 알려 준다")
    void outOfOrder() {
        threeCharges();

        Response response = ops(finalizeDay(D.minusDays(1)));

        assertHeld(response, "OUT_OF_ORDER", false);
        assertThat(response.text()).matches("\\{\"code\":\"OUT_OF_ORDER\",\"message\":\"[^\"]+\","
                + "\"requestId\":\"req-[^\"]+\",\"retryable\":false,\"details\":\\{\"nextDate\":\"2027-01-05\"}}");
    }

    @Test
    @DisplayName("처리하지 않은 메시지가 있으면 409 UNPROCESSED_EVENTS이고 다시 시도할 수 있다")
    void unprocessed() {
        positions(1);

        Response response = ops(finalizeDay(D));

        assertHeld(response, "UNPROCESSED_EVENTS", true);
        assertThat(response.body().get("details").get("partitions").get(0).get("count").asLong()).isOne();
    }

    @Test
    @DisplayName("409의 토큰과 사유를 보내면 마감하고 사유를 저장한다. 사유와 토큰은 로그에 남기지 않는다")
    void reviewRoundTrip(CapturedOutput output) {
        quarantinedReceipt();

        Response held = ops(finalizeDay(D));
        assertHeld(held, "REVIEW_REQUIRED", false);
        JsonNode details = held.body().get("details");
        assertThat(details.get("issues").get(0).get("impact").asString()).isEqualTo("UNKNOWN_AMOUNT");
        String token = details.get("reviewToken").asString();

        Response done = ops(finalizeDay(D).contentType(MediaType.APPLICATION_JSON)
                .content("{\"reviewToken\":\"" + token + "\",\"reviewNote\":\"  비밀 사유 \"}"));

        assertThat(done.status()).as(done.text()).isEqualTo(200);
        assertThat(done.body().get("reviewNote").asString()).isEqualTo("비밀 사유");
        assertThat(output.getAll())
                .contains("date=2027-01-05 result=REVIEW_REQUIRED")
                .contains("date=2027-01-05 result=FINALIZED totalMilliKrw=0")
                .doesNotContain("비밀 사유", token);
    }

    @Test
    @DisplayName("다른 마감이 잠금을 놓지 않으면 409 IN_PROGRESS이고 details는 null이다")
    void inProgress() throws SQLException {
        try (Connection blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            try (Statement statement = blocker.createStatement()) {
                statement.execute("LOCK TABLE billing_statement IN SHARE ROW EXCLUSIVE MODE");

                Response response = ops(finalizeDay(D));

                assertHeld(response, "IN_PROGRESS", true);
                assertThat(response.body().get("details").isNull()).isTrue();
            } finally {
                blocker.rollback();
            }
        }
    }

    @Test
    @DisplayName("Kafka의 위치를 읽지 못하면 503 SETTLEMENT_UNAVAILABLE이고 원인은 응답에 넣지 않는다")
    void positionsUnavailable() {
        doThrow(new LogPositionsUnavailableException("broker-7에 닿지 못했습니다")).when(logPositions).read();

        Response response = ops(finalizeDay(D));

        assertHeld(response, 503, "SETTLEMENT_UNAVAILABLE", true);
        assertThat(response.text()).doesNotContain("broker-7");
    }

    @Test
    @DisplayName("토큰이 없거나 틀리면 날짜와 본문이 잘못됐어도 401이다")
    void unauthorized() {
        for (String token : new String[] {null, "", "wrong", "test-player-token"}) {
            assertHeld(send(daily("2027-13-01"), token), 401, "UNAUTHORIZED", false);
            assertHeld(send(get("/v1/billing/daily"), token), 401, "UNAUTHORIZED", false);
            assertHeld(send(post("/v1/billing/daily/2027-13-01/finalize").contentType(MediaType.APPLICATION_JSON)
                    .content("{"), token), 401, "UNAUTHORIZED", false);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"2027-13-01", "+999999999-12-31", "1999-12-31", "2100-01-02", "2027-1-5", "today"})
    @DisplayName("형식이 틀리거나 범위를 벗어난 날짜는 400이다")
    void invalidDate(String date) {
        assertHeld(ops(daily(date)), 400, "INVALID_REQUEST", false);
        assertHeld(ops(post("/v1/billing/daily/{date}/finalize", date)), 400, "INVALID_REQUEST", false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"2000-01-01", "2100-01-01"})
    @DisplayName("범위의 양 끝 날짜는 조회할 수 있다")
    void dateBounds(String date) {
        Response response = ops(daily(date));

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.body().get("status").asString()).isEqualTo("PROVISIONAL");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"reviewToken\":\"t\"}",
            "{\"reviewNote\":\"확인함\"}",
            "{\"reviewToken\":\" \",\"reviewNote\":\"확인함\"}",
            "{\"reviewToken\":\"t\",\"reviewNote\":\"  \"}",
            "{\"reviewToken\":\"t\",\"reviewNote\":\"a\\u0000b\"}",
            "{"})
    @DisplayName("확인 본문이 반쪽이거나 잘못됐으면 400이다")
    void invalidBody(String body) {
        assertHeld(ops(finalizeDay(D).contentType(MediaType.APPLICATION_JSON).content(body)),
                400, "INVALID_REQUEST", false);
        assertThat(TrackingTestData.count(jdbc, "billing_statement")).isZero();
    }

    @Test
    @DisplayName("본문이 8KiB를 넘으면 413이다")
    void tooLargeBody() {
        String body = "{\"reviewToken\":\"t\",\"reviewNote\":\"" + "a".repeat(9_000) + "\"}";

        assertHeld(ops(finalizeDay(D).contentType(MediaType.APPLICATION_JSON).content(body)),
                413, "PAYLOAD_TOO_LARGE", false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"reviewToken\":null,\"reviewNote\":null}"})
    @DisplayName("토큰과 사유가 둘 다 없으면 확인 없는 요청이다")
    void emptyReview(String body) {
        Response response = ops(finalizeDay(D).contentType(MediaType.APPLICATION_JSON).content(body));

        assertThat(response.status()).as(response.text()).isEqualTo(200);
    }

    @Test
    @DisplayName("확정 전에는 당일 합계, 이전 날짜의 미배정 금액, 미해결 건수를 보여 주고 아무것도 저장하지 않는다")
    void provisional() {
        charge("imp-1", D, 10_000);
        charge("imp-2", D, 700);
        entry("ADJUSTMENT", "imp-1", D, -200, "adj-1");
        charge("imp-3", D.minusDays(1), 4_000);
        entry("ADJUSTMENT", "imp-3", D.minusDays(2), -1_000, "adj-2");
        charge("imp-4", D.plusDays(1), 99_999);
        quarantinedReceipt();

        Response response = ops(daily(D.toString()));

        assertThat(response.status()).as(response.text()).isEqualTo(200);
        assertThat(response.text()).isEqualTo("""
                {"businessDate":"2027-01-05","status":"PROVISIONAL","currency":"KRW",\
                "charges":{"count":2,"milliKrw":10700},"adjustments":{"count":1,"milliKrw":-200},\
                "totalMilliKrw":10500,"totalKrw":11,"roundingMilliKrw":-500,\
                "unresolved":{"count":1,"estimatedMilliKrw":0,"unknownAmountCount":1},\
                "unsettledEarlier":{"count":2,"milliKrw":3000},\
                "issues":[{"state":"QUARANTINED","reason":"BROKEN_JSON","impact":"UNKNOWN_AMOUNT","count":1}]}""");
        for (String table : List.of("billing_statement", "billing_statement_entry", "billing_statement_cutoff",
                "billing_statement_issue")) {
            assertThat(TrackingTestData.count(jdbc, table)).as(table).isZero();
        }
    }

    @Test
    @DisplayName("JSON이 아닌 응답을 요구하면 마감하지 않고 406이다")
    void rejectsOtherResponseTypes() {
        threeCharges();

        Response response = ops(finalizeDay(D).accept(MediaType.APPLICATION_XML));

        assertThat(response.status()).isEqualTo(406);
        for (String table : List.of("billing_statement", "billing_statement_entry", "billing_statement_cutoff",
                "billing_statement_issue")) {
            assertThat(TrackingTestData.count(jdbc, table)).as(table).isZero();
        }
    }

    @Test
    @DisplayName("늦게 온 이른 날짜의 과금이 다음 정산에 들어간 뒤에는 그 날짜의 현황이 0이다")
    void provisionalExcludesSettledEntries() {
        LocalDate first = D.minusDays(1);
        LocalDate earlier = D.minusDays(3);
        charge("imp-1", first, 1_000);
        assertThat(ops(finalizeDay(first)).status()).isEqualTo(200);
        charge("imp-2", earlier, 700);
        entry("ADJUSTMENT", "imp-2", earlier, -200, "adj-1");
        assertThat(ops(daily(earlier.toString())).body().get("totalMilliKrw").asLong()).isEqualTo(500);
        assertThat(ops(finalizeDay(D)).body().get("lateCharges").get("milliKrw").asLong()).isEqualTo(700);

        JsonNode view = ops(daily(earlier.toString())).body();

        assertThat(view.get("status").asString()).isEqualTo("PROVISIONAL");
        assertThat(view.get("charges").get("count").asLong()).isZero();
        assertThat(view.get("charges").get("milliKrw").asLong()).isZero();
        assertThat(view.get("adjustments").get("count").asLong()).isZero();
        assertThat(view.get("totalMilliKrw").asLong()).isZero();
        assertThat(view.get("totalKrw").asLong()).isZero();
        assertThat(view.get("unsettledEarlier").get("count").asLong()).isZero();
    }

    private void positions(long end) {
        // doThrow로 바꾼 뒤에도 다시 정할 수 있게 한다
        when(logPositions.read()).thenReturn(
                new LogPositions.Snapshot(SOURCE_LOG, List.of(new PartitionRange(0, 0, end))));
    }

    private void threeCharges() {
        charge("imp-1", D, 9_999);
        charge("imp-2", D, 9_999);
        charge("imp-3", D, 9_999);
    }

    private void charge(String impressionId, LocalDate date, long amount) {
        entry("CHARGE", impressionId, date, amount, null);
    }

    private void entry(String type, String impressionId, LocalDate date, long amount, String adjustmentRef) {
        jdbc.sql("""
                        INSERT INTO ledger (impression_id, entry_type, amount_milli_krw, currency, business_date,
                                            billing_policy, created_at, adjustment_ref)
                        VALUES (:impressionId, :type, :amount, 'KRW', :date, 'CPM_V1', now(), :ref)
                        """)
                .param("impressionId", impressionId)
                .param("type", type)
                .param("amount", amount)
                .param("date", date)
                .param("ref", adjustmentRef)
                .update();
    }

    /** D에 받은 해석 실패 한 건. 끝 offset도 그 뒤로 옮긴다. */
    private void quarantinedReceipt() {
        processor.process(new AcceptedEvent(1, "pub-1", "e-seed", "imp-seed", AdEventType.IMPRESSION,
                Instant.parse("2027-01-05T03:00:00Z"), Instant.parse("2027-01-05T03:00:01Z")),
                new ReceiptPosition(SOURCE_LOG, 0, 0));
        jdbc.sql("""
                        UPDATE event_receipt SET disposition = 'QUARANTINED', reason = 'BROKEN_JSON',
                               publisher_id = NULL, event_id = NULL
                        """).update();
        positions(1);
    }

    private static MockHttpServletRequestBuilder finalizeDay(LocalDate date) {
        return post("/v1/billing/daily/{date}/finalize", date);
    }

    private static MockHttpServletRequestBuilder daily(String date) {
        return get("/v1/billing/daily").param("date", date);
    }

    private static void assertHeld(Response response, String code, boolean retryable) {
        assertHeld(response, 409, code, retryable);
    }

    private static void assertHeld(Response response, int status, String code, boolean retryable) {
        assertThat(response.status()).as(response.text()).isEqualTo(status);
        assertThat(response.body().get("code").asString()).isEqualTo(code);
        assertThat(response.body().get("retryable").asBoolean()).isEqualTo(retryable);
    }

    private Response ops(MockHttpServletRequestBuilder request) {
        return send(request, OPS);
    }

    private Response send(MockHttpServletRequestBuilder request, String opsToken) {
        try {
            if (opsToken != null) {
                request.header("X-Ops-Token", opsToken);
            }
            var response = mvc.perform(request).andReturn().getResponse();
            String text = response.getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
            return new Response(response.getStatus(), text, text.isEmpty() ? null : JSON.readTree(text));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private record Response(int status, String text, JsonNode body) {
    }
}
