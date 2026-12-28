package com.adlab.shared.token;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * {@code v1.<keyId>.<payload>.<HMAC-SHA256>} 형식의 추적 토큰을 만들고 검증한다.
 * 같은 입력이면 같은 문자열이 된다. 유효 기한 확인은 쓰는 쪽에서 한다.
 */
@Component
@EnableConfigurationProperties(TokenProperties.class)
public class TrackingTokenCodec {

    private static final String VERSION = "v1";
    private static final String ALGORITHM = "HmacSHA256";
    private static final int MIN_KEY_BYTES = 32;
    private static final int MAX_TOKEN_LENGTH = 2_048;
    private static final Pattern KEY_ID = Pattern.compile("[A-Za-z0-9_-]{1,32}");
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();

    private final Map<String, SecretKeySpec> keys;
    private final String activeKeyId;

    TrackingTokenCodec(TokenProperties properties) {
        this.keys = properties.keys().entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey,
                        entry -> key(entry.getKey(), entry.getValue())));
        this.activeKeyId = properties.activeKeyId();
        if (activeKeyId == null || !keys.containsKey(activeKeyId)) {
            throw new IllegalStateException("adlab.token.active-key-id에 해당하는 서명 키가 없습니다");
        }
    }

    public String activeKeyId() {
        return activeKeyId;
    }

    public String sign(TrackingToken token, String keyId) {
        SecretKeySpec key = keys.get(keyId);
        if (key == null) {
            throw new IllegalStateException("서명 키가 설정에 없습니다 keyId=" + keyId);
        }
        // ID에는 '|'가 올 수 없으므로 구분자로 쓴다
        String payload = String.join("|", token.impressionId(), token.sessionId(), token.decidedAt().toString(),
                token.playUntil().toString(), token.receiveUntil().toString());
        String signed = VERSION + "." + keyId + "." + ENCODER.encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        return signed + "." + mac(key, signed);
    }

    public TrackingToken verify(String token) {
        // 큰 입력은 나누거나 서명을 계산하기 전에 버린다
        if (token == null || token.length() > MAX_TOKEN_LENGTH) {
            throw new InvalidTokenException();
        }
        String[] parts = token.split("\\.", -1);
        if (parts.length != 4 || !VERSION.equals(parts[0]) || !keys.containsKey(parts[1])) {
            throw new InvalidTokenException();
        }
        String expected = mac(keys.get(parts[1]), parts[0] + "." + parts[1] + "." + parts[2]);
        // 디코딩한 값이 아니라 문자열을 비교해야 base64의 남는 비트를 바꾼 토큰도 거절한다
        if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                parts[3].getBytes(StandardCharsets.UTF_8))) {
            throw new InvalidTokenException();
        }
        String[] fields = new String(Base64.getUrlDecoder().decode(parts[2]), StandardCharsets.UTF_8).split("\\|", -1);
        return new TrackingToken(fields[0], fields[1], Instant.parse(fields[2]), Instant.parse(fields[3]),
                Instant.parse(fields[4]));
    }

    private static SecretKeySpec key(String keyId, String secret) {
        byte[] bytes = secret.getBytes(StandardCharsets.UTF_8);
        if (!KEY_ID.matcher(keyId).matches() || bytes.length < MIN_KEY_BYTES) {
            throw new IllegalStateException(
                    "adlab.token.keys의 keyId 형식이 틀렸거나 키가 32바이트보다 짧습니다 keyId=" + keyId);
        }
        return new SecretKeySpec(bytes, ALGORITHM);
    }

    private static String mac(SecretKeySpec key, String data) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(key);
            return ENCODER.encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
