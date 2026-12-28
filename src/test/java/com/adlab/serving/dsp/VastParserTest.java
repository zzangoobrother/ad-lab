package com.adlab.serving.dsp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.adlab.serving.dsp.VastParser.InvalidVastException;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class VastParserTest {

    private static final String URL = "https://media.example/a.mp4";

    private final VastParser parser = new VastParser(List.of("media.example"));

    static String vast(String duration, String url) {
        return "<VAST version=\"4.2\"><Ad id=\"a\"><InLine><Creatives><Creative><Linear><Duration>" + duration
                + "</Duration><MediaFiles><MediaFile delivery=\"progressive\" type=\"video/mp4\"><![CDATA[" + url
                + "]]></MediaFile></MediaFiles></Linear></Creative></Creatives></InLine></Ad></VAST>";
    }

    @Test
    @DisplayName("정상 InLine에서 길이와 MediaFile URL을 읽는다")
    void parsesInline() {
        assertThat(parser.parse(vast("00:00:30", URL))).isEqualTo(new VastParser.Vast(30, URL));
        assertThat(parser.parse(vast("00:01:05.000", URL)).durationSec()).isEqualTo(65);
    }

    @Test
    @DisplayName("DOCTYPE이 있으면 외부 엔터티를 읽지 않고 거절한다 (XXE)")
    void rejectsDoctype() {
        String xxe = "<!DOCTYPE VAST [<!ENTITY x SYSTEM \"file:///etc/passwd\">]>"
                + vast("00:00:30", URL).replace("<Creatives>", "<AdTitle>&x;</AdTitle><Creatives>");

        assertThatThrownBy(() -> parser.parse(xxe)).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("Wrapper는 거절한다")
    void rejectsWrapper() {
        String wrapper = vast("00:00:30", URL).replace("InLine>", "Wrapper>");

        assertThatThrownBy(() -> parser.parse(wrapper)).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("InLine과 Wrapper가 한 Ad에 함께 있으면 거절한다")
    void rejectsInlineWithWrapper() {
        String both = vast("00:00:30", URL).replace("</InLine>", "</InLine><Wrapper/>");

        assertThatThrownBy(() -> parser.parse(both)).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("버전은 4.0, 4.1, 4.2, 4.3만 받는다")
    void acceptsKnownVersionsOnly() {
        for (String version : List.of("4.0", "4.1", "4.2", "4.3")) {
            assertThat(parser.parse(vast("00:00:30", URL).replace("\"4.2\"", "\"" + version + "\"")).durationSec())
                    .isEqualTo(30);
        }
        for (String version : List.of("4.", "4.4", "4.10", "4.2.1", "4.x", "4")) {
            String xml = vast("00:00:30", URL).replace("\"4.2\"", "\"" + version + "\"");
            assertThatThrownBy(() -> parser.parse(xml)).as(version).isInstanceOf(InvalidVastException.class);
        }
    }

    @ParameterizedTest
    @DisplayName("https가 아니거나, 허용하지 않은 호스트이거나, 사용자 정보와 포트가 있는 URL은 거절한다")
    @ValueSource(strings = {
        "http://media.example/a.mp4",
        "https://evil.example/a.mp4",
        "https://media.example.evil.example/a.mp4",
        "https://sub.media.example/a.mp4",
        "https://media.example@evil.example/a.mp4",
        "https://user@media.example/a.mp4",
        "https://media.example:443/a.mp4",
        "https://media.example:/a.mp4",
        "//media.example/a.mp4",
        "https:a.mp4",
        "https://media.example/a b.mp4",
        ""
    })
    void rejectsUrl(String url) {
        assertThatThrownBy(() -> parser.parse(vast("00:00:30", url))).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("64KiB를 넘으면 거절한다")
    void rejectsOversize() {
        String big = vast("00:00:30", URL).replace("<Creatives>", "<AdTitle>" + "가".repeat(22_000) + "</AdTitle><Creatives>");

        assertThatThrownBy(() -> parser.parse(big)).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("요소를 지나치게 깊게 중첩하면 거절한다")
    void rejectsDeepNesting() {
        String deep = vast("00:00:30", URL)
                .replace("<Creatives>", "<e>".repeat(5000) + "</e>".repeat(5000) + "<Creatives>");

        assertThatThrownBy(() -> parser.parse(deep)).isInstanceOf(InvalidVastException.class);
    }

    @ParameterizedTest
    @DisplayName("깨진 XML, 다른 문서, 4.x가 아닌 버전, 잘못된 길이는 거절한다")
    @ValueSource(strings = {"", "<VAST version=\"4.2\"><Ad><InLine>", "<html/>", "<VAST version=\"4.2\"/>"})
    void rejectsBroken(String xml) {
        assertThatThrownBy(() -> parser.parse(xml)).isInstanceOf(InvalidVastException.class);
    }

    @Test
    @DisplayName("버전, 길이, 형식, 광고 수가 규격을 벗어나면 거절한다")
    void rejectsOutOfSubset() {
        String ok = vast("00:00:30", URL);
        String twoAds = ok.replace("</Ad></VAST>", "</Ad><Ad id=\"b\"><InLine/></Ad></VAST>");
        for (String xml : List.of(
                ok.replace("\"4.2\"", "\"3.0\""),
                vast("30", URL),
                vast("00:00:00", URL),
                vast("00:00:30.500", URL),
                vast("00:99:00", URL),
                ok.replace("video/mp4", "video/webm"),
                twoAds)) {
            assertThatThrownBy(() -> parser.parse(xml)).as(xml).isInstanceOf(InvalidVastException.class);
        }
    }
}
