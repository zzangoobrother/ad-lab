package com.adlab.ops;

import com.adlab.shared.ApiException;
import com.adlab.shared.ApiExceptionHandler;
import com.adlab.shared.ClientProperties;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/** {@code X-Ops-Token} 헤더로 운영자를 확인한다. 클라이언트 토큰과는 별개다. */
@Component
@EnableConfigurationProperties(OpsProperties.class)
public class OpsAuthenticator {

    public static final String HEADER = "X-Ops-Token";

    // 설정이 없으면 null
    private final byte[] digest;

    OpsAuthenticator(OpsProperties properties, ClientProperties clients) {
        String token = properties.token();
        if (!token.isBlank() && clients.clients().containsValue(token)) {
            throw new IllegalStateException("adlab.ops.token은 클라이언트 토큰과 달라야 합니다");
        }
        this.digest = token.isBlank() ? null : digest(token);
    }

    /** 요청 ID를 정하고, 운영 토큰이 아니면 401이다. */
    void authenticate(String token, HttpServletRequest request) {
        request.setAttribute(ApiExceptionHandler.REQUEST_ID, ApiExceptionHandler.newRequestId());
        authenticate(token);
    }

    void authenticate(String token) {
        // 길이를 맞춘 해시를 비교해 응답 시간으로 토큰을 추측하지 못하게 한다
        if (digest == null || token == null || !MessageDigest.isEqual(digest, digest(token))) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "인증에 실패했습니다", false);
        }
    }

    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
