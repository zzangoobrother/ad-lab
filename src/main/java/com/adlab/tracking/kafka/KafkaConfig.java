package com.adlab.tracking.kafka;

import com.adlab.shared.ConditionalOnRole;
import java.util.HashMap;
import java.util.Map;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * 원본 이벤트 토픽, 수락용 producer, worker의 listener 설정.
 * 값은 byte[]로 다루며, 유실에 관계된 설정은 설정 파일이 아니라 여기서 고정한다.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(KafkaSettings.class)
class KafkaConfig {

    static final String CONTAINER_FACTORY = "rawEventContainerFactory";

    // 기동할 때 broker에 연결해 토픽을 만든다. 광고 결정만 맡은 서버가 Kafka 장애로 늦게 뜨지 않게 뺀다
    @Bean
    @ConditionalOnRole({"collector", "worker"})
    NewTopic rawEventTopic(KafkaSettings settings) {
        return TopicBuilder.name(settings.topic())
                .partitions(settings.partitions())
                .replicas(settings.replicas())
                .build();
    }

    // 자동 설정된 factory의 설정에는 연결 정보(ConnectionDetails)가 반영돼 있다
    @Bean
    @ConditionalOnRole("collector")
    @ConditionalOnProperty(name = "adlab.intake", havingValue = "kafka", matchIfMissing = true)
    KafkaEventIntake kafkaEventIntake(ProducerFactory<?, ?> autoConfigured, AcceptedEventCodec codec,
            KafkaSettings settings) {
        return KafkaEventIntake.create(autoConfigured.getConfigurationProperties(), codec,
                settings.topic(), settings.maxPending());
    }

    @Bean(CONTAINER_FACTORY)
    ConcurrentKafkaListenerContainerFactory<String, byte[]> rawEventContainerFactory(
            ConsumerFactory<?, ?> autoConfigured, KafkaProperties properties, KafkaSettings settings,
            MeterRegistry meterRegistry) {
        Map<String, Object> config = new HashMap<>(autoConfigured.getConfigurationProperties());
        // 그룹 offset이 없거나 범위를 벗어나도 건너뛰지 않는다
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // 지운 토픽을 consumer가 기본 파티션 수로 다시 만들지 않게 한다
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        // 한 번에 읽은 것이 한 트랜잭션이 된다. 차기를 기다리지는 않는다(fetch.min.bytes 기본값 1)
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, settings.maxBatch());

        var factory = new ConcurrentKafkaListenerContainerFactory<String, byte[]>();
        var consumers = new DefaultKafkaConsumerFactory<String, byte[]>(
                config, new StringDeserializer(), new ByteArrayDeserializer());
        // 직접 만든 factory는 자동으로 연결되지 않는다. 적체(records-lag)를 지표로 본다
        // records-lag는 읽어 간 위치 기준이라 0이어도 처리 완료를 뜻하지 않는다
        consumers.addListener(new MicrometerConsumerListener<>(meterRegistry));
        factory.setConsumerFactory(consumers);
        factory.setConcurrency(settings.concurrency());
        factory.setAutoStartup(properties.getListener().isAutoStartup());
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(AckMode.BATCH);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                new FixedBackOff(settings.retryInterval().toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS));
        // 기본값은 일부 예외를 재시도 없이 건너뛴다. 어떤 예외든 다시 처리한다
        errorHandler.setClassifications(Map.of(), true);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
