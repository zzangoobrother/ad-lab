package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.IntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {"adlab.roles=serving", "adlab.ops.token=test-ops-token"})
class OpsRoleTest {

    @Autowired
    MockMvc mvc;

    @Test
    @DisplayName("worker가 아니면 조회는 되고 재처리는 열지 않는다")
    void replayOnlyOnWorker() throws Exception {
        assertThat(mvc.perform(get("/v1/billing/ledger?impressionId=imp-1").header("X-Ops-Token", "test-ops-token"))
                .andReturn().getResponse().getStatus()).isEqualTo(200);
        assertThat(mvc.perform(post("/v1/ops/events/replay").header("X-Ops-Token", "test-ops-token"))
                .andReturn().getResponse().getStatus()).isEqualTo(404);
    }

    @Test
    @DisplayName("worker가 아니면 정산 API는 열지 않는다")
    void settlementOnlyOnWorker() throws Exception {
        assertThat(mvc.perform(get("/v1/billing/daily?date=2027-01-05").header("X-Ops-Token", "test-ops-token"))
                .andReturn().getResponse().getStatus()).isEqualTo(404);
        assertThat(mvc.perform(post("/v1/billing/daily/2027-01-05/finalize").header("X-Ops-Token", "test-ops-token"))
                .andReturn().getResponse().getStatus()).isEqualTo(404);
    }
}
