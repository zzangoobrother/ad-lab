package com.adlab.shared.token;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class TrackingTokenCodecTest {

    private static final String KEY_1 = "unit-signing-key-1-0123456789abcdef012345";
    private static final String KEY_2 = "unit-signing-key-2-0123456789abcdef012345";

    private final TrackingTokenCodec codec = codec("k1", Map.of("k1", KEY_1));

    private final TrackingToken token = new TrackingToken("imp-1", "ps:1.a_b-c",
            Instant.parse("2026-12-27T03:00:00.123456Z"),
            Instant.parse("2026-12-27T03:15:00.123456Z"),
            Instant.parse("2027-01-03T03:00:00.123456Z"));

    @Test
    @DisplayName("서명한 토큰을 검증하면 같은 내용이 나온다")
    void roundTrips() {
        String signed = codec.sign(token, "k1");

        assertThat(signed).startsWith("v1.k1.");
        assertThat(codec.verify(signed)).isEqualTo(token);
    }

    @Test
    @DisplayName("같은 입력은 같은 문자열이 된다")
    void isDeterministic() {
        assertThat(codec.sign(token, "k1")).isEqualTo(codec.sign(token, "k1"));
    }

    @Test
    @DisplayName("어느 위치든 한 글자를 바꾸면 검증에 실패한다")
    void rejectsAnySingleCharacterChange() {
        String signed = codec.sign(token, "k1");

        for (int i = 0; i < signed.length(); i++) {
            char changed = signed.charAt(i) == 'A' ? 'B' : 'A';
            String tampered = signed.substring(0, i) + changed + signed.substring(i + 1);
            assertThatThrownBy(() -> codec.verify(tampered)).isInstanceOf(InvalidTokenException.class);
        }
    }

    @Test
    @DisplayName("모르는 keyId와 형식이 틀린 문자열은 거절한다")
    void rejectsUnknownKeyAndMalformed() {
        String signedByOther = codec("k2", Map.of("k2", KEY_2)).sign(token, "k2");

        for (String bad : new String[] {signedByOther, "", "v1.k1.abc", "v1.k1.a.b.c", "v2.k1.a.b"}) {
            assertThatThrownBy(() -> codec.verify(bad)).isInstanceOf(InvalidTokenException.class);
        }
        assertThatThrownBy(() -> codec.verify(null)).isInstanceOf(InvalidTokenException.class);
    }

    @Test
    @DisplayName("2,048자를 넘는 토큰은 서명이 맞아도 거절한다")
    void rejectsTooLongToken() {
        TrackingToken longToken = new TrackingToken("imp-1", "s".repeat(2_000),
                token.decidedAt(), token.playUntil(), token.receiveUntil());
        String signed = codec.sign(longToken, "k1");

        assertThat(signed.length()).isGreaterThan(2_048);
        assertThatThrownBy(() -> codec.verify(signed)).isInstanceOf(InvalidTokenException.class);
    }

    @Test
    @DisplayName("활성 키를 바꿔도 이전 키로 서명한 토큰이 검증된다")
    void verifiesAfterRotation() {
        String old = codec.sign(token, "k1");
        TrackingTokenCodec rotated = codec("k2", Map.of("k1", KEY_1, "k2", KEY_2));

        assertThat(rotated.activeKeyId()).isEqualTo("k2");
        assertThat(rotated.verify(old)).isEqualTo(token);
        assertThat(rotated.sign(token, "k1")).isEqualTo(old);
    }

    @Test
    @DisplayName("서명 키가 없거나 32바이트보다 짧으면 만들 수 없고, 오류에 키 값을 담지 않는다")
    void rejectsMissingOrShortKey() {
        String shortKey = "0123456789012345678901234567890";

        assertThatThrownBy(() -> codec(null, Map.of("k1", KEY_1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> codec("k1", null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> codec("k9", Map.of("k1", KEY_1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> codec("k1", Map.of("k1", shortKey)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining(shortKey);
        assertThat(new TokenProperties("k1", Map.of("k1", KEY_1)).toString()).doesNotContain(KEY_1);
    }

    private static TrackingTokenCodec codec(String activeKeyId, Map<String, String> keys) {
        return new TrackingTokenCodec(new TokenProperties(activeKeyId, keys));
    }
}
