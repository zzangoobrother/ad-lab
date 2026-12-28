package com.adlab.shared;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpStatus;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

/**
 * {@link LimitedBody} 본문의 크기 상한.
 * 본문을 읽기 직전에 동작하므로 그 전에 인증에 실패한 요청의 본문은 읽지 않는다.
 * Content-Length를 믿지 않고 실제로 읽은 바이트로 판단한다.
 */
@ControllerAdvice
public class BodySizeLimit extends RequestBodyAdviceAdapter {

    public static final int MAX_BYTES = 8 * 1024;

    @Override
    public boolean supports(MethodParameter parameter, Type targetType,
            Class<? extends HttpMessageConverter<?>> converterType) {
        return parameter.hasParameterAnnotation(LimitedBody.class);
    }

    @Override
    public HttpInputMessage beforeBodyRead(HttpInputMessage message, MethodParameter parameter, Type targetType,
            Class<? extends HttpMessageConverter<?>> converterType) throws IOException {
        // 상한을 한 바이트라도 넘으면 나머지는 읽지 않는다
        byte[] body = message.getBody().readNBytes(MAX_BYTES + 1);
        if (body.length > MAX_BYTES) {
            throw new ApiException(HttpStatus.CONTENT_TOO_LARGE, "PAYLOAD_TOO_LARGE",
                    "요청 본문은 8KiB까지입니다", false);
        }
        return new BufferedMessage(message.getHeaders(), body);
    }

    private record BufferedMessage(HttpHeaders headers, byte[] body) implements HttpInputMessage {

        @Override
        public HttpHeaders getHeaders() {
            return headers;
        }

        @Override
        public InputStream getBody() {
            return new ByteArrayInputStream(body);
        }
    }
}
