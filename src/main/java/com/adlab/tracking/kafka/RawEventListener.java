package com.adlab.tracking.kafka;

import com.adlab.shared.ConditionalOnRole;
import com.adlab.tracking.application.EventBatchProcessor;
import com.adlab.tracking.application.EventBatchProcessor.Input;
import com.adlab.tracking.application.EventProcessor;
import com.adlab.tracking.domain.ReceiptPosition;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

/**
 * 수락한 이벤트를 읽어 처리한다. poll 한 번에 읽은 것을 한 트랜잭션으로 처리하고, 실패하면 롤백한 뒤
 * 같은 목록을 한 건씩 처리한다. 한 건 처리의 예외(DB 오류 등)는 실패한 레코드를 담아 던진다. 그 앞의
 * offset만 커밋되고 그 레코드부터 다시 받는다. 이벤트로 해석할 수 없는 메시지만 격리하고 넘어간다.
 *
 * <p>수신 위치의 로그 이름은 {@code <토픽 이름>@<토픽 ID>}다. 토픽을 다시 만들면 offset이 0부터
 * 시작하므로, 이름만 쓰면 새 메시지가 옛 수신 기록과 겹쳐 REPLAYED로 버려진다. 토픽 ID는 파티션을
 * 할당받은 뒤 첫 메시지에서 읽고, offset이 앞으로 나아가지 않았으면 다시 읽는다.
 */
@Component
@ConditionalOnRole("worker")
public class RawEventListener implements ConsumerSeekAware {

    static final String ID = "rawEvents";

    private static final Logger log = LoggerFactory.getLogger(RawEventListener.class);

    private record LogPosition(String sourceLog, long offset) {
    }

    private final EventProcessor processor;
    private final EventBatchProcessor batchProcessor;
    private final AcceptedEventCodec codec;
    private final KafkaAdmin admin;
    private final KafkaSettings settings;
    private final Map<TopicPartition, LogPosition> positions = new ConcurrentHashMap<>();

    RawEventListener(EventProcessor processor, EventBatchProcessor batchProcessor, AcceptedEventCodec codec,
            KafkaAdmin admin, KafkaSettings settings) {
        this.processor = processor;
        this.batchProcessor = batchProcessor;
        this.codec = codec;
        this.admin = admin;
        this.settings = settings;
    }

    public String getTopic() {
        return settings.topic();
    }

    public String getGroupId() {
        return settings.groupId();
    }

    @KafkaListener(id = ID, topics = "#{__listener.topic}", groupId = "#{__listener.groupId}",
            containerFactory = KafkaConfig.CONTAINER_FACTORY)
    void onMessages(List<ConsumerRecord<String, byte[]>> records) {
        List<Input> inputs;
        try {
            inputs = records.stream().map(this::input).toList();
        } catch (RuntimeException e) {
            // 아직 아무것도 처리하지 않았다. 뒤의 레코드를 담으면 그 앞의 메시지가 넘어간다
            throw new BatchListenerFailedException("처리 준비에 실패했습니다", e, records.getFirst());
        }
        if (inputs.size() > 1) {
            try {
                batchProcessor.process(inputs);
                return;
            } catch (RuntimeException e) {
                log.warn("묶음 처리에 실패해 한 건씩 처리합니다 size={} cause={}", inputs.size(), e.getClass().getName());
            }
        }
        // 정렬하거나 중복을 빼지 않고 받은 순서대로 처리한다. 실패한 레코드의 앞은 모두 커밋된 상태다
        for (int i = 0; i < inputs.size(); i++) {
            try {
                processOne(inputs.get(i));
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("메시지 처리에 실패했습니다", e, records.get(i));
            }
        }
    }

    private Input input(ConsumerRecord<String, byte[]> record) {
        ReceiptPosition position = new ReceiptPosition(sourceLog(record), record.partition(), record.offset());
        try {
            return Input.of(codec.decode(record.value()), position);
        } catch (InvalidMessageException e) {
            return Input.invalid(record.value(), e.getMessage(), position);
        }
    }

    private void processOne(Input input) {
        if (input.event() == null) {
            processor.quarantineRaw(input.raw(), input.reason(), input.position());
        } else {
            processor.process(input.event(), input.position());
        }
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        assignments.keySet().forEach(positions::remove);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        partitions.forEach(positions::remove);
    }

    private String sourceLog(ConsumerRecord<String, byte[]> record) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        LogPosition last = positions.get(partition);
        String sourceLog = last != null && record.offset() > last.offset()
                ? last.sourceLog()
                : SourceLogs.of(record.topic(), topicId(record.topic()));
        positions.put(partition, new LogPosition(sourceLog, record.offset()));
        return sourceLog;
    }

    // 읽지 못하면 예외가 올라가 같은 메시지를 다시 처리한다. 이름만으로 처리하지 않는다
    private Uuid topicId(String topic) {
        TopicDescription description = admin.describeTopics(topic).get(topic);
        if (description == null || Uuid.ZERO_UUID.equals(description.topicId())) {
            throw new IllegalStateException("토픽 ID를 읽지 못했습니다: " + topic);
        }
        return description.topicId();
    }
}
