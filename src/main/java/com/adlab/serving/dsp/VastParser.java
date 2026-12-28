package com.adlab.serving.dsp;

import java.io.IOException;
import java.io.StringReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.helpers.DefaultHandler;

/** VAST 4.x InLine의 사용 범위만 읽는다. 광고 하나, Linear 하나만 받는다. */
final class VastParser {

    static final int MAX_BYTES = 64 * 1024;

    private static final Pattern DURATION = Pattern.compile("(\\d{2}):([0-5]\\d):([0-5]\\d)(\\.000)?");

    private static final Set<String> VERSIONS = Set.of("4.0", "4.1", "4.2", "4.3");

    record Vast(int durationSec, String mediaRef) {
    }

    static final class InvalidVastException extends RuntimeException {
        InvalidVastException(String message) {
            super(message);
        }
    }

    private final Set<String> allowedMediaHosts;

    VastParser(List<String> allowedMediaHosts) {
        this.allowedMediaHosts = Set.copyOf(allowedMediaHosts);
    }

    Vast parse(String xml) {
        if (xml.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw new InvalidVastException("vast_too_large");
        }
        Element root = document(xml);
        if (!root.getTagName().equals("VAST") || !VERSIONS.contains(root.getAttribute("version"))) {
            throw new InvalidVastException("vast_version");
        }
        Element ad = only(root, "Ad");
        if (!children(ad, "Wrapper").isEmpty()) {
            throw new InvalidVastException("vast_wrapper");
        }
        Element inline = only(ad, "InLine");
        Element linear = linear(inline);
        Matcher duration = DURATION.matcher(only(linear, "Duration").getTextContent().strip());
        if (!duration.matches()) {
            throw new InvalidVastException("vast_duration");
        }
        int seconds = Integer.parseInt(duration.group(1)) * 3600
                + Integer.parseInt(duration.group(2)) * 60
                + Integer.parseInt(duration.group(3));
        if (seconds == 0) {
            throw new InvalidVastException("vast_duration");
        }
        String mediaRef = children(only(linear, "MediaFiles"), "MediaFile").stream()
                .filter(file -> file.getAttribute("type").equals("video/mp4"))
                .map(file -> file.getTextContent().strip())
                .filter(this::allowed)
                .findFirst()
                .orElseThrow(() -> new InvalidVastException("vast_media_file"));
        return new Vast(seconds, mediaRef);
    }

    private static Element linear(Element inline) {
        List<Element> linears = children(only(inline, "Creatives"), "Creative").stream()
                .flatMap(creative -> children(creative, "Linear").stream())
                .toList();
        if (linears.size() != 1) {
            throw new InvalidVastException("vast_linear");
        }
        return linears.getFirst();
    }

    /** 호스트가 허용 목록과 정확히 같고 사용자 정보와 포트가 없는 https URL만 통과한다. */
    private boolean allowed(String url) {
        try {
            URI uri = new URI(url);
            return "https".equals(uri.getScheme())
                    && uri.getHost() != null
                    && uri.getHost().equals(uri.getRawAuthority())
                    && allowedMediaHosts.contains(uri.getHost());
        } catch (URISyntaxException e) {
            return false;
        }
    }

    private static Element document(String xml) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            // DOCTYPE을 금지해 XXE와 엔터티 확장을 막는다
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute("jdk.xml.maxElementDepth", "64");
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            DocumentBuilder builder = factory.newDocumentBuilder();
            // 기본 처리기는 오류를 표준 오류에 출력한다
            builder.setErrorHandler(new DefaultHandler());
            return builder.parse(new InputSource(new StringReader(xml))).getDocumentElement();
        } catch (SAXException | IOException e) {
            throw new InvalidVastException("vast_xml");
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException("XML 파서를 만들 수 없다", e);
        }
    }

    private static Element only(Element parent, String name) {
        List<Element> found = children(parent, name);
        if (found.size() != 1) {
            throw new InvalidVastException("vast_" + name.toLowerCase(java.util.Locale.ROOT));
        }
        return found.getFirst();
    }

    private static List<Element> children(Element parent, String name) {
        List<Element> found = new ArrayList<>();
        for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && element.getTagName().equals(name)) {
                found.add(element);
            }
        }
        return found;
    }
}
