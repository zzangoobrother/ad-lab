package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback;

/** 수신 위치의 토픽 ID를 언제 다시 읽는지 확인한다. */
class RawEventListenerTest {

    private static final Uuid OLD = new Uuid(1, 1);
    private static final Uuid NEW = new Uuid(2, 2);
    private static final TopicPartition PARTITION = new TopicPartition("t", 0);

    private final EventProcessor processor = mock(EventProcessor.class);
    private final KafkaAdmin admin = mock(KafkaAdmin.class);
    private final RawEventListener listener = new RawEventListener(processor, new AcceptedEventCodec(), admin,
            new KafkaSettings("t", "g", 1, (short) 1, 1, Duration.ofSeconds(1), 1));

    @Test
    @DisplayName("offset이 앞으로 나아가는 동안에는 읽어 둔 토픽 ID를 쓰고, 뒤로 가거나 같으면 다시 읽는다")
    void rereadsWhenOffsetDoesNotAdvance() {
        topicIs(OLD);
        listener.onMessage(record(0));
        topicIs(NEW);
        listener.onMessage(record(1));
        listener.onMessage(record(1));

        InOrder order = Mockito.inOrder(processor);
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 0));
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 1));
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(NEW, 1));
    }

    @Test
    @DisplayName("파티션을 다시 할당받거나 회수당하면 offset이 앞서 있어도 토픽 ID를 다시 읽는다")
    void rereadsAfterRebalance() {
        topicIs(OLD);
        listener.onMessage(record(0));
        topicIs(NEW);
        listener.onPartitionsAssigned(Map.of(PARTITION, 0L), mock(ConsumerSeekCallback.class));
        listener.onMessage(record(1));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(NEW, 1));

        topicIs(OLD);
        listener.onPartitionsRevoked(Set.of(PARTITION));
        listener.onMessage(record(2));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 2));
    }

    @Test
    @DisplayName("토픽 ID를 읽지 못하면 처리하지 않고 예외를 던진다")
    void failsWithoutTopicId() {
        when(admin.describeTopics("t")).thenReturn(Map.of());
        assertThatThrownBy(() -> listener.onMessage(record(0))).isInstanceOf(IllegalStateException.class);
        topicIs(Uuid.ZERO_UUID);
        assertThatThrownBy(() -> listener.onMessage(record(0))).isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(processor);
    }

    private void topicIs(Uuid id) {
        when(admin.describeTopics("t")).thenReturn(Map.of("t", new TopicDescription("t", false, List.of(), Set.of(), id)));
    }

    private static ConsumerRecord<String, byte[]> record(long offset) {
        return new ConsumerRecord<>("t", 0, offset, "k", null);
    }

    private static ReceiptPosition at(Uuid id, long offset) {
        return new ReceiptPosition("t@" + id, 0, offset);
    }
}
