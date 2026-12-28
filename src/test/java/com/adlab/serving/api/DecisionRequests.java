package com.adlab.serving.api;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 광고 결정 요청을 만들고 보내는 테스트 도우미. */
final class DecisionRequests {

    static final String TOKEN = "test-player-token";
    static final String PLACEMENT = "live-midroll";

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private DecisionRequests() {
    }

    static Map<String, Object> request(String breakId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("playbackSessionId", "ps-1");
        body.put("breakId", breakId);
        body.put("placementId", PLACEMENT);
        body.put("deviceType", "CTV");
        body.put("contentType", "LIVE");
        body.put("viewerKey", "synthetic-profile-01");
        body.put("requestedAds", 2);
        body.put("breakDurationSec", 60);
        return body;
    }

    static Response send(MockMvc mvc, Map<String, Object> body) {
        return send(mvc, TOKEN, JSON.writeValueAsString(body));
    }

    static Response send(MockMvc mvc, String token, String body) {
        try {
            var builder = post("/v1/ad-decisions").contentType(MediaType.APPLICATION_JSON).content(body);
            if (token != null) {
                builder.header("X-Client-Token", token);
            }
            MvcResult result = mvc.perform(builder).andReturn();
            String text = result.getResponse().getContentAsString();
            return new Response(result.getResponse().getStatus(), text,
                    text.isEmpty() ? null : JSON.readTree(text));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    record Response(int status, String text, JsonNode body) {

        String string(String field) {
            JsonNode node = body.get(field);
            return node == null || node.isNull() ? null : node.asString();
        }

        JsonNode ads() {
            return body.get("ads");
        }
    }
}
