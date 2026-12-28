package com.adlab.shared;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/** {@code X-Client-Token} 헤더로 호출자를 확인한다. */
@Component
@EnableConfigurationProperties(ClientProperties.class)
public class ClientAuthenticator {

    public static final String HEADER = "X-Client-Token";

    // 이벤트의 publisherId로 저장되므로 같은 형식이어야 한다
    private static final Pattern CLIENT_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");

    private final Map<String, byte[]> digests;

    ClientAuthenticator(ClientProperties properties) {
        // 빈 토큰이나 겹치는 토큰이 있으면 호출자를 구분할 수 없다
        if (properties.clients().values().stream().anyMatch(String::isBlank)
                || new HashSet<>(properties.clients().values()).size() != properties.clients().size()) {
            throw new IllegalStateException("adlab.clients의 토큰은 비어 있지 않고 서로 달라야 합니다");
        }
        // source 확인과 운영 조회는 clientId의 대소문자를 구분하지 않는다. 겹치면 다른 발행자의 이벤트와 섞인다
        Set<String> ids = properties.clients().keySet();
        if (ids.stream().map(id -> id.toLowerCase(Locale.ROOT)).distinct().count() != ids.size()
                || !ids.stream().allMatch(id -> CLIENT_ID.matcher(id).matches())) {
            throw new IllegalStateException(
                    "adlab.clients의 clientId는 [A-Za-z0-9._:-] 1~64자이고 대소문자를 빼고도 서로 달라야 합니다");
        }
        this.digests = properties.clients().entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> digest(entry.getValue())));
    }

    /** @return 토큰의 주인인 clientId */
    public String authenticate(String token) {
        String clientId = null;
        if (token != null) {
            byte[] given = digest(token);
            // 길이를 맞춘 해시를 끝까지 비교해 응답 시간으로 토큰을 추측하지 못하게 한다
            for (Map.Entry<String, byte[]> entry : digests.entrySet()) {
                if (MessageDigest.isEqual(entry.getValue(), given)) {
                    clientId = entry.getKey();
                }
            }
        }
        if (clientId == null) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "인증에 실패했습니다", false);
        }
        return clientId;
    }

    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
