package com.mockdsp;

import com.mockdsp.FaultController.Fault;
import com.mockdsp.FaultController.Mode;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

/** OpenRTB 2.6 일부를 흉내 낸 결정적 입찰 API. */
@RestController
public class BidController {

    private static final int DURATION_SEC = 30;
    private static final long PRICE_KRW = 8000;
    private static final String CURRENCY = "KRW";
    private static final int DRIP_CHUNKS = 10;

    record BidRequest(String id, List<Imp> imp, List<String> cur) {
    }

    record Imp(String id, Video video, BigDecimal bidfloor, String bidfloorcur) {
    }

    record Video(List<String> mimes, Integer minduration, Integer maxduration) {
    }

    record BidResponse(String id, String cur, List<SeatBid> seatbid) {
    }

    record SeatBid(List<Bid> bid) {
    }

    record Bid(String id, String impid, long price, String crid, int dur, String adm) {
    }

    record Stats(long bidRequests) {
    }

    private final FaultController faults;
    private final ObjectMapper json;
    private final AtomicLong bidRequests = new AtomicLong();

    BidController(FaultController faults, ObjectMapper json) {
        this.faults = faults;
        this.json = json;
    }

    @PostMapping("/mock-dsp/v1/bid")
    ResponseEntity<byte[]> bid(@RequestBody BidRequest request, HttpServletResponse response)
            throws IOException, InterruptedException {
        bidRequests.incrementAndGet();
        if (request.id() == null || request.imp() == null || request.imp().stream().anyMatch(i -> i == null || i.id() == null)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "id와 imp[].id는 필수다");
        }
        Fault fault = faults.current();
        if (fault.mode() != Mode.DRIP) {
            Thread.sleep(fault.delayMs());
        }
        if (fault.mode() == Mode.ERROR) {
            return ResponseEntity.internalServerError().build();
        }

        List<Bid> bids = fault.mode() == Mode.NO_BID ? List.of() : bids(request, fault.mode() == Mode.INVALID);
        if (bids.isEmpty()) {
            if (fault.mode() == Mode.DRIP) {
                Thread.sleep(fault.delayMs());
            }
            return ResponseEntity.noContent().build();
        }
        byte[] body = json.writeValueAsBytes(new BidResponse(request.id(), CURRENCY, List.of(new SeatBid(bids))));
        if (fault.mode() == Mode.DRIP) {
            drip(response, body, fault.delayMs());
            // 응답을 직접 썼으므로 null을 돌려준다
            return null;
        }
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body);
    }

    @GetMapping("/mock-dsp/v1/stats")
    Stats stats() {
        return new Stats(bidRequests.get());
    }

    @DeleteMapping("/mock-dsp/v1/stats")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void resetStats() {
        bidRequests.set(0);
    }

    private List<Bid> bids(BidRequest request, boolean broken) {
        if (request.cur() != null && !request.cur().isEmpty() && !request.cur().contains(CURRENCY)) {
            return List.of();
        }
        List<Bid> bids = new ArrayList<>();
        for (int i = 0; i < request.imp().size(); i++) {
            Imp imp = request.imp().get(i);
            if (!fits(imp)) {
                continue;
            }
            // 순번으로 만들어 같은 요청이면 같은 값, imp끼리는 다른 값이 된다
            String crid = "mock-cr-" + (i + 1);
            String adm = broken ? "<VAST version=\"4.2\"><Ad><InLine>" : vast(crid);
            bids.add(new Bid("mock-bid-" + (i + 1), imp.id(), PRICE_KRW, crid, DURATION_SEC, adm));
        }
        return bids;
    }

    private boolean fits(Imp imp) {
        Video video = imp.video();
        if (video != null && video.maxduration() != null && video.maxduration() < DURATION_SEC) {
            return false;
        }
        if (video != null && video.minduration() != null && video.minduration() > DURATION_SEC) {
            return false;
        }
        if (video != null && video.mimes() != null && !video.mimes().isEmpty() && !video.mimes().contains("video/mp4")) {
            return false;
        }
        if (imp.bidfloorcur() != null && !CURRENCY.equals(imp.bidfloorcur())) {
            return false;
        }
        return imp.bidfloor() == null || imp.bidfloor().compareTo(BigDecimal.valueOf(PRICE_KRW)) <= 0;
    }

    private static String vast(String crid) {
        return """
                <VAST version="4.2">\
                <Ad id="%1$s"><InLine>\
                <AdSystem>mock-dsp</AdSystem>\
                <AdServingId>%1$s</AdServingId>\
                <AdTitle>%1$s</AdTitle>\
                <Impression><![CDATA[https://media.example/impression/%1$s]]></Impression>\
                <Creatives><Creative>\
                <UniversalAdId idRegistry="mock-dsp">%1$s</UniversalAdId>\
                <Linear><Duration>00:00:%2$02d</Duration><MediaFiles>\
                <MediaFile delivery="progressive" type="video/mp4" width="1920" height="1080">\
                <![CDATA[https://media.example/%1$s.mp4]]></MediaFile>\
                </MediaFiles></Linear>\
                </Creative></Creatives>\
                </InLine></Ad></VAST>""".formatted(crid, DURATION_SEC);
    }

    /** 헤더를 먼저 보낸 뒤 본문을 delayMs에 걸쳐 나눠 보낸다. */
    private static void drip(HttpServletResponse response, byte[] body, long delayMs) throws InterruptedException {
        try {
            response.setStatus(HttpServletResponse.SC_OK);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.flushBuffer();
            OutputStream out = response.getOutputStream();
            for (int i = 0; i < DRIP_CHUNKS; i++) {
                Thread.sleep(delayMs * (i + 1) / DRIP_CHUNKS - delayMs * i / DRIP_CHUNKS);
                int from = body.length * i / DRIP_CHUNKS;
                out.write(body, from, body.length * (i + 1) / DRIP_CHUNKS - from);
                out.flush();
            }
        } catch (IOException e) {
            // 호출자가 시간 예산을 넘겨 연결을 끊는 것은 정상 흐름이다
        }
    }
}
