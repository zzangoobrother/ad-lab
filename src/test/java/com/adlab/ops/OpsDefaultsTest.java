package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.IntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

/** 운영 토큰을 설정하지 않은 기본 상태. */
@IntegrationTest
@AutoConfigureMockMvc
class OpsDefaultsTest {

    @Autowired
    MockMvc mvc;

    @Test
    @DisplayName("운영 토큰이 비어 있으면 어떤 토큰으로도 401이다")
    void closedWithoutToken() throws Exception {
        for (String token : new String[] {"", " ", "anything", "test-player-token"}) {
            assertThat(mvc.perform(get("/v1/decisions/dec-1").header("X-Ops-Token", token))
                    .andReturn().getResponse().getStatus()).isEqualTo(401);
            assertThat(mvc.perform(post("/v1/ops/events/replay").header("X-Ops-Token", token))
                    .andReturn().getResponse().getStatus()).isEqualTo(401);
        }
    }
}
