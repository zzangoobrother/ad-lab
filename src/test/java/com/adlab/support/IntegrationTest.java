package com.adlab.support;

import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.context.annotation.Import;

/**
 * 모든 통합 테스트에 붙이는 애너테이션.
 * PostgreSQL과 Kafka 컨테이너는 JVM당 하나씩만 띄워 공유하고, 테스트마다 모든 표를 비운다.
 * 설정을 바꿔야 하는 테스트는 {@code @TestPropertySource}를 함께 붙인다.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Inherited
@SpringBootTest
@ImportTestcontainers(SharedContainers.class)
@Import(Fixtures.class)
@ExtendWith(DatabaseCleaner.class)
public @interface IntegrationTest {
}
