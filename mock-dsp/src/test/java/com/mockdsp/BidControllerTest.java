package com.mockdsp;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.w3c.dom.Document;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BidControllerTest {

    private final HttpClient http = HttpClient.newHttpClient();
    private final ObjectMapper json = new ObjectMapper();

    @LocalServerPort
    int port;

    @BeforeEach
    void reset() throws Exception {
        fault("NORMAL", 0);
        send("DELETE", "/mock-dsp/v1/stats", null);
    }

    @Test
    @DisplayName("imp 하나에 KRW 8000원, 30초 입찰 하나를 돌려준다")
    void bidsOnce() throws Exception {
        var response = bid(request(imp("1", 60, 1000)));

        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode body = json.readTree(response.body());
        assertThat(body.path("id").asString()).isEqualTo("req-1");
        assertThat(body.path("cur").asString()).isEqualTo("KRW");
        assertThat(body.path("seatbid").size()).isEqualTo(1);
        JsonNode bids = body.path("seatbid").path(0).path("bid");
        assertThat(bids.size()).isEqualTo(1);
        JsonNode bid = bids.path(0);
        assertThat(bid.path("id").asString()).isNotBlank();
        assertThat(bid.path("impid").asString()).isEqualTo("1");
        assertThat(bid.path("price").asLong()).isEqualTo(8000);
        assertThat(bid.path("dur").asInt()).isEqualTo(30);
        assertThat(bid.path("crid").asString()).matches("[A-Za-z0-9._:-]{1,64}");
    }

    @Test
    @DisplayName("adm은 VAST 4.2 InLine이고 MediaFile과 Duration이 입찰과 일치한다")
    void admIsInlineVast() throws Exception {
        JsonNode bid = json.readTree(bid(request(imp("1", 30, 0))).body()).path("seatbid").path(0).path("bid").path(0);

        Document vast = parse(bid.path("adm").asString());
        assertThat(vast.getDocumentElement().getTagName()).isEqualTo("VAST");
        assertThat(vast.getDocumentElement().getAttribute("version")).isEqualTo("4.2");
        assertThat(vast.getElementsByTagName("InLine").getLength()).isEqualTo(1);
        assertThat(text(vast, "Duration")).isEqualTo("00:00:30");
        assertThat(text(vast, "MediaFile")).isEqualTo("https://media.example/" + bid.path("crid").asString() + ".mp4");
    }

    @Test
    @DisplayName("같은 요청에는 같은 응답을 준다")
    void deterministic() throws Exception {
        String request = request(imp("1", 60, 0), imp("2", 60, 0));

        assertThat(bid(request).body()).isEqualTo(bid(request).body());
    }

    @Test
    @DisplayName("imp가 여러 개면 imp마다 서로 다른 crid를 준다")
    void distinctCreatives() throws Exception {
        JsonNode bids = json.readTree(bid(request(imp("1", 60, 0), imp("2", 60, 0), imp("3", 60, 0))).body())
                .path("seatbid").path(0).path("bid");

        List<String> impids = new ArrayList<>();
        List<String> crids = new ArrayList<>();
        bids.forEach(b -> {
            impids.add(b.path("impid").asString());
            crids.add(b.path("crid").asString());
        });
        assertThat(impids).containsExactly("1", "2", "3");
        assertThat(crids).doesNotHaveDuplicates();
    }

    @Test
    @DisplayName("30초가 안 들어가거나 최저가가 8000원보다 높은 imp는 무입찰이다")
    void skipsUnfitImps() throws Exception {
        JsonNode bids = json.readTree(bid(request(imp("short", 29, 0), imp("pricey", 60, 8001), imp("ok", 30, 8000))).body())
                .path("seatbid").path(0).path("bid");

        assertThat(bids.size()).isEqualTo(1);
        assertThat(bids.path(0).path("impid").asString()).isEqualTo("ok");
    }

    @Test
    @DisplayName("mimes에 video/mp4가 없는 imp는 무입찰이고, mimes가 없거나 비어 있으면 허용한다")
    void filtersByMimes() throws Exception {
        String webm = imp("webm", 60, 0).replace("video/mp4", "video/webm");
        String absent = imp("absent", 60, 0).replace("\"mimes\":[\"video/mp4\"],", "");
        String empty = imp("empty", 60, 0).replace("[\"video/mp4\"]", "[]");

        JsonNode bids = json.readTree(bid(request(webm, absent, empty)).body()).path("seatbid").path(0).path("bid");

        List<String> impids = new ArrayList<>();
        bids.forEach(b -> impids.add(b.path("impid").asString()));
        assertThat(impids).containsExactly("absent", "empty");
        assertThat(bid(request(webm)).statusCode()).isEqualTo(204);
    }

    @Test
    @DisplayName("delayMs는 5000까지 허용하고 넘으면 400이며 기존 설정이 남는다")
    void limitsDelay() throws Exception {
        assertThat(fault("DELAY", 5000).statusCode()).isEqualTo(200);
        assertThat(fault("NO_BID", 0).statusCode()).isEqualTo(200);

        assertThat(fault("ERROR", 5001).statusCode()).isEqualTo(400);

        assertThat(bid(request(imp("1", 60, 0))).statusCode()).isEqualTo(204);
    }

    @Test
    @DisplayName("입찰이 하나도 없으면 204")
    void noContentWhenNothingFits() throws Exception {
        assertThat(bid(request(imp("1", 15, 0))).statusCode()).isEqualTo(204);
        String usdOnly = request(imp("1", 60, 0)).replace("[\"KRW\"]", "[\"USD\"]");
        assertThat(bid(usdOnly).statusCode()).isEqualTo(204);
    }

    @Test
    @DisplayName("id나 imp가 없는 요청은 400")
    void rejectsIncompleteRequest() throws Exception {
        assertThat(bid("{\"imp\":[]}").statusCode()).isEqualTo(400);
        assertThat(bid("{\"id\":\"r\"}").statusCode()).isEqualTo(400);
    }

    @Test
    @DisplayName("NO_BID 모드는 204")
    void noBidMode() throws Exception {
        fault("NO_BID", 0);

        assertThat(bid(request(imp("1", 60, 0))).statusCode()).isEqualTo(204);
    }

    @Test
    @DisplayName("DELAY와 NORMAL은 delayMs 뒤에 정상 응답한다")
    void delays() throws Exception {
        for (String mode : List.of("DELAY", "NORMAL")) {
            fault(mode, 300);
            long start = System.nanoTime();

            var response = bid(request(imp("1", 60, 0)));

            assertThat(elapsedMs(start)).isGreaterThanOrEqualTo(300);
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("\"price\":8000");
        }
    }

    @Test
    @DisplayName("ERROR 모드는 500")
    void errorMode() throws Exception {
        fault("ERROR", 0);

        assertThat(bid(request(imp("1", 60, 0))).statusCode()).isEqualTo(500);
    }

    @Test
    @DisplayName("INVALID 모드는 깨진 VAST가 든 200")
    void invalidMode() throws Exception {
        fault("INVALID", 0);

        var response = bid(request(imp("1", 60, 0)));

        assertThat(response.statusCode()).isEqualTo(200);
        String adm = json.readTree(response.body()).path("seatbid").path(0).path("bid").path(0).path("adm").asString();
        assertThat(adm).startsWith("<VAST");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> parse(adm)).isInstanceOf(org.xml.sax.SAXException.class);
    }

    @Test
    @DisplayName("DRIP 모드는 헤더를 먼저 보내고 본문을 delayMs 동안 흘려보낸다")
    void dripMode() throws Exception {
        String normal = bid(request(imp("1", 60, 0))).body();
        fault("DRIP", 1000);
        long start = System.nanoTime();

        HttpResponse<InputStream> response = http.send(
                builder("POST", "/mock-dsp/v1/bid", request(imp("1", 60, 0))).build(), BodyHandlers.ofInputStream());
        long headerMs = elapsedMs(start);
        InputStream in = response.body();
        ByteArrayOutputStream received = new ByteArrayOutputStream();
        received.write(in.read());
        long firstChunkMs = elapsedMs(start);
        in.transferTo(received);
        long totalMs = elapsedMs(start);
        byte[] body = received.toByteArray();

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(headerMs).isLessThan(500);
        assertThat(totalMs).isGreaterThanOrEqualTo(1000);
        // 한 번에 보내면 첫 바이트와 마지막 바이트가 함께 도착한다
        assertThat(firstChunkMs).isLessThan(500);
        assertThat(totalMs - firstChunkMs).isGreaterThanOrEqualTo(500);
        assertThat(new String(body, StandardCharsets.UTF_8)).isEqualTo(normal);
    }

    @Test
    @DisplayName("모르는 mode, 없는 mode, 음수 delayMs는 400이고 설정이 바뀌지 않는다")
    void rejectsBadFault() throws Exception {
        assertThat(fault("BOOM", 0).statusCode()).isEqualTo(400);
        assertThat(fault("ERROR", -1).statusCode()).isEqualTo(400);
        assertThat(send("PUT", "/mock-dsp/v1/fault", "{\"delayMs\":0}").statusCode()).isEqualTo(400);
        assertThat(bid(request(imp("1", 60, 0))).statusCode()).isEqualTo(200);
    }

    @Test
    @DisplayName("장애 모드와 관계없이 입찰 요청 수를 세고 DELETE로 0이 된다")
    void countsBidRequests() throws Exception {
        bid(request(imp("1", 60, 0)));
        fault("ERROR", 0);
        bid(request(imp("1", 60, 0)));

        assertThat(send("GET", "/mock-dsp/v1/stats", null).body()).isEqualTo("{\"bidRequests\":2}");
        send("DELETE", "/mock-dsp/v1/stats", null);
        assertThat(send("GET", "/mock-dsp/v1/stats", null).body()).isEqualTo("{\"bidRequests\":0}");
    }

    private static String imp(String id, int maxDuration, long bidFloor) {
        return """
                {"id":"%s","video":{"mimes":["video/mp4"],"minduration":1,"maxduration":%d},"bidfloor":%d,"bidfloorcur":"KRW"}"""
                .formatted(id, maxDuration, bidFloor);
    }

    private static String request(String... imps) {
        return "{\"id\":\"req-1\",\"imp\":[" + String.join(",", imps) + "],\"tmax\":80,\"cur\":[\"KRW\"]}";
    }

    private HttpResponse<String> bid(String body) throws Exception {
        return send("POST", "/mock-dsp/v1/bid", body);
    }

    private HttpResponse<String> fault(String mode, long delayMs) throws Exception {
        return send("PUT", "/mock-dsp/v1/fault", "{\"mode\":\"%s\",\"delayMs\":%d}".formatted(mode, delayMs));
    }

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        return http.send(builder(method, path, body).build(), BodyHandlers.ofString());
    }

    private HttpRequest.Builder builder(String method, String path, String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body));
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static Document parse(String xml) throws Exception {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    }

    private static String text(Document document, String tag) {
        return document.getElementsByTagName(tag).item(0).getTextContent().trim();
    }
}
