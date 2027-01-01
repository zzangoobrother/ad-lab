package com.adlab.support;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * JVM 전체가 공유하는 컨테이너.
 * Spring은 컨텍스트를 닫을 때 컨테이너 빈의 stop()을 부르므로, 다른 컨텍스트가 계속 쓸 수 있게 무시한다.
 * 컨테이너는 JVM이 끝난 뒤 Testcontainers의 Ryuk이 지운다.
 */
public final class SharedContainers {

    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new SharedPostgres();

    @ServiceConnection
    static final KafkaContainer KAFKA = new SharedKafka();

    private SharedContainers() {
    }

    /** 연결 정보를 직접 구성하는 테스트용. 아직 띄우지 않았으면 띄운다. */
    public static PostgreSQLContainer postgres() {
        POSTGRES.start();
        return POSTGRES;
    }

    private static final class SharedPostgres extends PostgreSQLContainer {

        private SharedPostgres() {
            super("postgres:18.7-alpine");
            // 설정이 다른 테스트마다 컨텍스트(연결 풀 20개)가 캐시에 남으므로 기본 연결 수 100을 늘린다.
            // 캐시는 최대 32개라 640개까지 쓸 수 있다
            withCommand("postgres", "-c", "fsync=off", "-c", "max_connections=700");
        }

        @Override
        public void stop() {
            // 공유 컨테이너는 컨텍스트 종료와 함께 멈추지 않는다
        }
    }

    private static final class SharedKafka extends KafkaContainer {

        private SharedKafka() {
            super("apache/kafka:4.4.0");
        }

        @Override
        public void stop() {
            // 공유 컨테이너는 컨텍스트 종료와 함께 멈추지 않는다
        }
    }
}
