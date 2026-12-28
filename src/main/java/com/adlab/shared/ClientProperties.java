package com.adlab.shared;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** {@code adlab.clients.<clientId>=<토큰>}. */
@ConfigurationProperties("adlab")
public record ClientProperties(Map<String, String> clients) {

    public ClientProperties {
        clients = clients == null ? Map.of() : Map.copyOf(clients);
    }

    @Override
    public String toString() {
        // 토큰이 로그에 남지 않게 ID만 보인다
        return "ClientProperties" + clients.keySet();
    }
}
