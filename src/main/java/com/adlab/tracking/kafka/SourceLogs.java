package com.adlab.tracking.kafka;

import org.apache.kafka.common.Uuid;

/** 수신 위치의 로그 이름. 수신 기록과 기준 위치가 같은 값을 써야 서로 견줄 수 있다. */
final class SourceLogs {

    private SourceLogs() {
    }

    static String of(String topic, Uuid topicId) {
        return topic + "@" + topicId;
    }
}
