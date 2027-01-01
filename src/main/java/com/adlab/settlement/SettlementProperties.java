package com.adlab.settlement;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code adlab.settlement.*} 설정.
 *
 * @param catchUpTimeout worker가 기준 위치까지 처리하기를 기다리는 시간
 * @param lockTimeout 다른 마감이 끝나기를 기다리는 시간
 * @param socketTimeout 마감이 쓰는 연결의 네트워크 시간 제한. 기본 5초로는 큰 배정을 마치지 못한다
 */
@ConfigurationProperties("adlab.settlement")
public record SettlementProperties(
        @DefaultValue("30s") Duration catchUpTimeout,
        @DefaultValue("30s") Duration lockTimeout,
        @DefaultValue("10m") Duration socketTimeout) {
}
