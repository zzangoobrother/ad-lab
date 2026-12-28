package com.adlab.shared.token;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code adlab.token.active-key-id}와 {@code adlab.token.keys.<keyId>}.
 * 키는 문자열의 UTF-8 바이트를 그대로 쓰며 32바이트 이상이어야 한다.
 */
@ConfigurationProperties("adlab.token")
public record TokenProperties(String activeKeyId, Map<String, String> keys) {

    public TokenProperties {
        keys = keys == null ? Map.of() : Map.copyOf(keys);
    }

    @Override
    public String toString() {
        // 키 값이 로그에 남지 않게 ID만 보인다
        return "TokenProperties[activeKeyId=" + activeKeyId + ", keys=" + keys.keySet() + "]";
    }
}
