package com.adlab.shared;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ClientAuthenticatorTest {

    @Test
    @DisplayName("토큰의 주인을 돌려주고, 모르는 토큰과 없는 토큰은 401이다")
    void authenticates() {
        ClientAuthenticator authenticator = authenticator(Map.of("player", "t-1", "ssai", "t-2"));

        assertThat(authenticator.authenticate("t-2")).isEqualTo("ssai");
        assertThatThrownBy(() -> authenticator.authenticate("t-3")).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> authenticator.authenticate(null)).isInstanceOf(ApiException.class);
    }

    @Test
    @DisplayName("비었거나 겹치는 토큰, 대소문자만 다른 clientId, 이벤트에 쓸 수 없는 clientId면 기동에 실패한다")
    void rejectsAmbiguousClients() {
        // source와 운영 조회는 clientId의 대소문자를 구분하지 않는다
        List<Map<String, String>> invalid = List.of(
                Map.of("player", " "),
                Map.of("player", "same", "ssai", "same"),
                Map.of("player", "t-1", "Player", "t-2"),
                Map.of("has space", "t-1"),
                Map.of("p".repeat(65), "t-1"));

        invalid.forEach(clients -> assertThatThrownBy(() -> authenticator(clients)).as(clients.keySet().toString())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("t-1").hasMessageNotContaining("same"));
    }

    private static ClientAuthenticator authenticator(Map<String, String> clients) {
        return new ClientAuthenticator(new ClientProperties(clients));
    }
}
