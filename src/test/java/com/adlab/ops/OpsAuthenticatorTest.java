package com.adlab.ops;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.shared.ApiException;
import com.adlab.shared.ClientProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class OpsAuthenticatorTest {

    private final ClientProperties clients = new ClientProperties(Map.of("player", "client-token"));

    @Test
    @DisplayName("운영 토큰이 클라이언트 토큰과 같으면 기동에 실패하고 메시지에 토큰을 담지 않는다")
    void rejectsSharedToken() {
        assertThatThrownBy(() -> new OpsAuthenticator(new OpsProperties("client-token"), clients))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("client-token");
    }

    @Test
    @DisplayName("설정한 토큰만 통과한다")
    void authenticates() {
        OpsAuthenticator authenticator = new OpsAuthenticator(new OpsProperties("ops-token"), clients);

        assertThatCode(() -> authenticator.authenticate("ops-token")).doesNotThrowAnyException();
        assertThatThrownBy(() -> authenticator.authenticate("ops-toke")).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> authenticator.authenticate(null)).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> new OpsAuthenticator(new OpsProperties(""), clients).authenticate(""))
                .isInstanceOf(ApiException.class);
    }
}
