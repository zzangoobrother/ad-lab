package com.adlab.ops;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** {@code adlab.ops.token}. 비어 있으면 운영 API를 모두 거절한다. */
@ConfigurationProperties("adlab.ops")
public record OpsProperties(@DefaultValue("") String token) {

    @Override
    public String toString() {
        // 토큰이 로그에 남지 않게 한다
        return "OpsProperties";
    }
}
