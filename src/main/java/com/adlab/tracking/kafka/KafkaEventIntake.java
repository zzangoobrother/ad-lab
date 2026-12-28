package com.adlab.tracking.kafka;

import com.adlab.tracking.application.EventIntake;
import com.adlab.tracking.application.IntakeOverloadedException;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/** broker가 저장을 확인한 뒤에만 반환하는 수락 방식. key는 impressionId다. */
public class KafkaEventIntake implements EventIntake, DisposableBean {

    /** send가 막히는 시간까지 포함한 대기 한도. */
    private static final Duration ACK_BUDGET = Duration.ofMillis(500);

    private final KafkaOperations<String, byte[]> kafka;
    private final AcceptedEventCodec codec;
    private final String topic;
    private final Semaphore pending;
    private Runnable closer = () -> { };

    KafkaEventIntake(KafkaOperations<String, byte[]> kafka, AcceptedEventCodec codec, String topic,
            int maxPending) {
        this.kafka = kafka;
        this.codec = codec;
        this.topic = topic;
        this.pending = new Semaphore(maxPending);
    }

    /** 연결 설정에 수락 보장에 필요한 설정을 덮어써 전용 producer를 만든다. */
    static KafkaEventIntake create(Map<String, Object> connectionConfig, AcceptedEventCodec codec, String topic,
            int maxPending) {
        Map<String, Object> config = new HashMap<>(connectionConfig);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 200);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 400);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 500);
        var factory = new DefaultKafkaProducerFactory<>(config, new StringSerializer(), new ByteArraySerializer());
        KafkaEventIntake intake = new KafkaEventIntake(new KafkaTemplate<>(factory), codec, topic, maxPending);
        intake.closer = factory::destroy;
        return intake;
    }

    @Override
    public void accept(AcceptedEvent event) {
        if (!pending.tryAcquire()) {
            throw new IntakeOverloadedException("처리를 기다리는 이벤트가 너무 많습니다");
        }
        try {
            send(event);
        } finally {
            // 허가는 요청 스레드만 돌려주므로 늦게 끝나는 전송이 있어도 한 번만 반납한다
            pending.release();
        }
    }

    private void send(AcceptedEvent event) {
        long deadline = System.nanoTime() + ACK_BUDGET.toNanos();
        try {
            CompletableFuture<SendResult<String, byte[]>> sent =
                    kafka.send(topic, event.impressionId(), codec.encode(event));
            // send가 한도를 넘겨 반환했어도 이미 성공한 전송이면 수락한다. broker가 저장을 확인했으므로 사실에 맞는다
            sent.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IntakeUnavailableException("이벤트 저장 확인을 기다리다 중단됐습니다", e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new IntakeUnavailableException("이벤트 저장을 확인하지 못했습니다", e);
        }
    }

    int availablePermits() {
        return pending.availablePermits();
    }

    @Override
    public void destroy() {
        closer.run();
    }
}
