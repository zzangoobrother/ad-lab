package com.adlab.serving.api;

import static com.adlab.serving.api.DecisionRequests.request;
import static com.adlab.serving.api.DecisionRequests.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.adlab.support.Fixtures;
import com.adlab.support.IntegrationTest;
import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.kafka.RawEventListener;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/** 광고 결정만 맡은 서버에는 Kafka를 쓰는 빈이 없다. broker 없이 뜨는 것은 DatabaseOutageTest가 함께 확인한다. */
@IntegrationTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "adlab.roles=serving")
class ServingRoleTest {

    @Autowired
    ApplicationContext context;

    @Autowired
    MockMvc mvc;

    @Autowired
    Fixtures fixtures;

    @Test
    @DisplayName("Kafka를 쓰는 빈과 이벤트 API 없이 광고를 결정한다")
    void decidesWithoutKafkaBeans() throws Exception {
        assertThat(context.getBeansOfType(NewTopic.class)).isEmpty();
        assertThat(context.getBeansOfType(EventIntake.class)).isEmpty();
        assertThat(context.getBeansOfType(RawEventListener.class)).isEmpty();
        fixtures.placement(DecisionRequests.PLACEMENT, "LIVE", 2, 60, "SLATE");

        assertThat(send(mvc, request("b1")).string("outcome")).isEqualTo("NO_FILL");
        assertThat(mvc.perform(post("/v1/ad-events").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andReturn().getResponse().getStatus()).isEqualTo(404);
    }
}
