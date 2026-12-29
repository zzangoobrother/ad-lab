package com.adlab.tracking.kafka;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code adlab.kafka.*} 설정.
 *
 * @param retryInterval 처리에 실패한 메시지를 다시 처리하기까지의 간격
 * @param maxPending broker 확인을 기다릴 수 있는 수락 요청 수
 * @param maxBatch worker가 한 트랜잭션으로 처리하는 최대 메시지 수(1~1000). 1이면 한 건씩 처리한다
 */
@ConfigurationProperties("adlab.kafka")
public record KafkaSettings(
        @DefaultValue("ad.raw-events.v1") String topic,
        @DefaultValue("ad-billing-v1") String groupId,
        @DefaultValue("6") int partitions,
        @DefaultValue("1") short replicas,
        @DefaultValue("3") int concurrency,
        @DefaultValue("1s") Duration retryInterval,
        @DefaultValue("2000") int maxPending,
        @DefaultValue("200") int maxBatch) {

    public KafkaSettings {
        if (maxBatch < 1 || maxBatch > 1000) {
            throw new IllegalArgumentException("adlab.kafka.max-batch는 1~1000이어야 합니다: " + maxBatch);
        }
    }
}
