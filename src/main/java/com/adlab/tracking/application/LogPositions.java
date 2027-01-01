package com.adlab.tracking.application;

import java.util.List;

/** 수락한 이벤트가 쌓이는 로그의 현재 위치. */
public interface LogPositions {

    /** @param end 다음에 쓸 offset */
    record PartitionRange(int partition, long start, long end) {
    }

    /**
     * @param sourceLog 수신 기록의 로그 이름과 같은 값
     * @param partitions partition 오름차순
     */
    record Snapshot(String sourceLog, List<PartitionRange> partitions) {
    }

    /** @throws LogPositionsUnavailableException 위치를 읽지 못했을 때 */
    Snapshot read();
}
