package com.adlab.serving.dsp;

import java.util.List;

/** OpenRTB 2.6 요청의 사용 범위. 응답은 입찰별로 걸러야 해서 DspClient가 트리로 읽는다. */
public final class OpenRtbMessages {

    private OpenRtbMessages() {
    }

    public record BidRequest(String id, List<Imp> imp, long tmax, List<String> cur) {
    }

    public record Imp(String id, Video video, long bidfloor, String bidfloorcur) {
    }

    public record Video(List<String> mimes, int minduration, int maxduration) {
    }
}
