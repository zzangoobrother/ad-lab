package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import com.adlab.tracking.domain.ReceiptPosition;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback;

/** 수신 위치의 토픽 ID를 언제 다시 읽는지 확인한다. */
class RawEventListenerTest {

    private static final Uuid OLD = new Uuid(1, 1);
    private static final Uuid NEW = new Uuid(2, 2);
    private static final TopicPartition PARTITION = new TopicPartition("t", 0);

    private final EventProcessor processor = mock(EventProcessor.class);
    private final EventBatchProcessor batchProcessor = mock(EventBatchProcessor.class);
    private final KafkaAdmin admin = mock(KafkaAdmin.class);
    private final RawEventListener listener = new RawEventListener(processor, batchProcessor,
            new AcceptedEventCodec(), admin,
            new KafkaSettings("t", "g", 1, (short) 1, 1, Duration.ofSeconds(1), 1, 200));

    @Test
    @DisplayName("offset이 앞으로 나아가는 동안에는 읽어 둔 토픽 ID를 쓰고, 뒤로 가거나 같으면 다시 읽는다")
    void rereadsWhenOffsetDoesNotAdvance() {
        topicIs(OLD);
        listener.onMessages(one(record(0)));
        topicIs(NEW);
        listener.onMessages(one(record(1)));
        listener.onMessages(one(record(1)));

        InOrder order = Mockito.inOrder(processor);
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 0));
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 1));
        order.verify(processor).quarantineRaw(null, "NULL_VALUE", at(NEW, 1));
    }

    @Test
    @DisplayName("파티션을 다시 할당받거나 회수당하면 offset이 앞서 있어도 토픽 ID를 다시 읽는다")
    void rereadsAfterRebalance() {
        topicIs(OLD);
        listener.onMessages(one(record(0)));
        topicIs(NEW);
        listener.onPartitionsAssigned(Map.of(PARTITION, 0L), mock(ConsumerSeekCallback.class));
        listener.onMessages(one(record(1)));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(NEW, 1));

        topicIs(OLD);
        listener.onPartitionsRevoked(Set.of(PARTITION));
        listener.onMessages(one(record(2)));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 2));
    }

    @Test
    @DisplayName("토픽 ID를 읽지 못하면 처리하지 않고 예외를 던진다")
    void failsWithoutTopicId() {
        when(admin.describeTopics("t")).thenReturn(Map.of());
        assertThatThrownBy(() -> listener.onMessages(one(record(0))))
                .isInstanceOf(BatchListenerFailedException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        topicIs(Uuid.ZERO_UUID);
        assertThatThrownBy(() -> listener.onMessages(one(record(0))))
                .isInstanceOf(BatchListenerFailedException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        verifyNoInteractions(processor, batchProcessor);
    }

    @Test
    @DisplayName("토픽 ID 조회가 목록 중간에서 실패하면 첫 레코드로 실패를 알리고 아무것도 처리하지 않는다")
    void failsAtFirstRecordWhenTopicIdFailsMidway() {
        when(admin.describeTopics("t"))
                .thenReturn(Map.of("t", new TopicDescription("t", false, List.of(), Set.of(), OLD)))
                .thenReturn(Map.of());
        ConsumerRecord<String, byte[]> first = record(0);
        ConsumerRecord<String, byte[]> other = new ConsumerRecord<>("t", 1, 0, "k", null);

        assertThatThrownBy(() -> listener.onMessages(List.of(first, other)))
                .isInstanceOfSatisfying(BatchListenerFailedException.class,
                        e -> assertThat(e.getRecord()).isSameAs(first));
        verifyNoInteractions(processor, batchProcessor);
    }

    @Test
    @DisplayName("여러 건은 묶음으로, 한 건은 한 건 처리 경로로 처리한다")
    void usesSinglePathForOneRecord() {
        topicIs(OLD);
        listener.onMessages(one(record(0)));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 0));
        verifyNoInteractions(batchProcessor);

        listener.onMessages(List.of(record(1), record(2)));
        verify(batchProcessor).process(anyList());
        verifyNoMoreInteractions(processor);
    }

    @Test
    @DisplayName("묶음이 실패하면 받은 순서대로 한 건씩 처리하고 실패한 원본 레코드를 담아 던진다")
    void reportsFailedOriginalRecord() {
        topicIs(OLD);
        when(batchProcessor.process(anyList())).thenThrow(new IllegalStateException("묶음 실패"));
        doThrow(new IllegalStateException("한 건 실패"))
                .when(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 1));
        List<ConsumerRecord<String, byte[]>> records = List.of(record(0), record(1), record(2));

        assertThatThrownBy(() -> listener.onMessages(records))
                .isInstanceOfSatisfying(BatchListenerFailedException.class,
                        e -> assertThat(e.getRecord()).isSameAs(records.get(1)));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 0));
        verify(processor).quarantineRaw(null, "NULL_VALUE", at(OLD, 1));
        verifyNoMoreInteractions(processor);
    }

    @Test
    @DisplayName("파티션이 섞인 목록도 받은 순서대로 처리해, 실패한 원본 레코드의 앞만 처리하고 그 레코드를 담아 던진다")
    void stopsAtFailedRecordAcrossPartitions() {
        topicIs(OLD);
        AcceptedEventCodec codec = new AcceptedEventCodec();
        List<AcceptedEvent> events = IntStream.range(0, 5)
                .mapToObj(i -> KafkaTestSupport.event("e-" + i, "imp-" + i, AdEventType.IMPRESSION))
                .toList();
        int[] partitions = {0, 1, 0, 1, 0};
        long[] offsets = {0, 0, 1, 1, 2};
        List<ConsumerRecord<String, byte[]>> records = IntStream.range(0, 5)
                .mapToObj(i -> new ConsumerRecord<>("t", partitions[i], offsets[i], "k", codec.encode(events.get(i))))
                .toList();
        List<ReceiptPosition> positions = IntStream.range(0, 5)
                .mapToObj(i -> new ReceiptPosition("t@" + OLD, partitions[i], offsets[i]))
                .toList();
        when(batchProcessor.process(anyList())).thenThrow(new IllegalStateException("묶음 실패"));
        doThrow(new IllegalStateException("한 건 실패"))
                .when(processor).process(events.get(2), positions.get(2));

        assertThatThrownBy(() -> listener.onMessages(records))
                .isInstanceOfSatisfying(BatchListenerFailedException.class,
                        e -> assertThat(e.getRecord()).isSameAs(records.get(2)));

        InOrder order = Mockito.inOrder(processor);
        for (int i = 0; i <= 2; i++) {
            order.verify(processor).process(events.get(i), positions.get(i));
        }
        verifyNoMoreInteractions(processor);
    }

    private void topicIs(Uuid id) {
        when(admin.describeTopics("t")).thenReturn(Map.of("t", new TopicDescription("t", false, List.of(), Set.of(), id)));
    }

    private static ConsumerRecord<String, byte[]> record(long offset) {
        return new ConsumerRecord<>("t", 0, offset, "k", null);
    }

    private static List<ConsumerRecord<String, byte[]>> one(ConsumerRecord<String, byte[]> record) {
        return List.of(record);
    }

    private static ReceiptPosition at(Uuid id, long offset) {
        return new ReceiptPosition("t@" + id, 0, offset);
    }
}
