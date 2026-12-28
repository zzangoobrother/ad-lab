package com.mockdsp;

import java.util.Arrays;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** 입찰 API에 주입할 장애를 설정한다. */
@RestController
public class FaultController {

    enum Mode { NORMAL, NO_BID, DELAY, ERROR, INVALID, DRIP }

    private static final long MAX_DELAY_MS = 5000;

    record Fault(Mode mode, long delayMs) {
    }

    record FaultRequest(String mode, Long delayMs) {
    }

    private volatile Fault current = new Fault(Mode.NORMAL, 0);

    Fault current() {
        return current;
    }

    @PutMapping("/mock-dsp/v1/fault")
    Fault change(@RequestBody FaultRequest request) {
        Mode mode = Arrays.stream(Mode.values())
                .filter(m -> m.name().equals(request.mode()))
                .findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "알 수 없는 mode"));
        long delayMs = request.delayMs() == null ? 0 : request.delayMs();
        if (delayMs < 0 || delayMs > MAX_DELAY_MS) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "delayMs는 0 이상 " + MAX_DELAY_MS + " 이하여야 한다");
        }
        Fault changed = new Fault(mode, delayMs);
        current = changed;
        return changed;
    }
}
