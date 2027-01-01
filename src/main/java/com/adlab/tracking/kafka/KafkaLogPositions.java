package com.adlab.tracking.kafka;

import com.adlab.shared.ConditionalOnRole;
import com.adlab.shared.Deadline;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/**
 * 원본 이벤트 토픽의 ID와 파티션별 시작·끝 offset을 읽는다.
 * 시작을 끝보다 먼저 읽는다. 그사이 지워진 메시지는 "지워짐"이 아니라 "처리 대기"로 보여 마감이 보류된다.
 */
@Component
@ConditionalOnRole("worker")
class KafkaLogPositions implements LogPositions {

    // client를 만들고 닫는 시간까지 10초 안에 끝나게 한다
    private static final Duration LIMIT = Duration.ofSeconds(9);

    private final KafkaAdmin kafkaAdmin;
    private final KafkaSettings settings;
    private final Function<Map<String, Object>, Admin> clients;

    @Autowired
    KafkaLogPositions(KafkaAdmin kafkaAdmin, KafkaSettings settings) {
        this(kafkaAdmin, settings, Admin::create);
    }

    // 테스트가 조회를 가로챌 때 쓴다
    KafkaLogPositions(KafkaAdmin kafkaAdmin, KafkaSettings settings, Function<Map<String, Object>, Admin> clients) {
        this.kafkaAdmin = kafkaAdmin;
        this.settings = settings;
        this.clients = clients;
    }

    @Override
    public Snapshot read() {
        Deadline deadline = Deadline.after(LIMIT);
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) LIMIT.toMillis());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) LIMIT.toMillis());
        try {
            Admin admin = clients.apply(config);
            try {
                return read(admin, deadline);
            } finally {
                // 실패했을 때 남은 요청을 기다리지 않는다
                admin.close(Duration.ZERO);
            }
        } catch (LogPositionsUnavailableException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable(e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw unavailable(e);
        }
    }

    private Snapshot read(Admin admin, Deadline deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        TopicDescription before = describe(admin, deadline);
        List<TopicPartition> partitions = before.partitions().stream()
                .map(info -> new TopicPartition(settings.topic(), info.partition()))
                .sorted((a, b) -> Integer.compare(a.partition(), b.partition()))
                .toList();
        Map<TopicPartition, Long> starts = offsets(admin, partitions, OffsetSpec.earliest(), deadline);
        Map<TopicPartition, Long> ends = offsets(admin, partitions, OffsetSpec.latest(), deadline);
        // 그사이 토픽을 다시 만들었으면 옛 ID에 새 offset이 붙고, 파티션이 늘었으면 새 파티션이 빠진다
        TopicDescription after = describe(admin, deadline);
        if (!after.topicId().equals(before.topicId()) || after.partitions().size() != partitions.size()) {
            throw new LogPositionsUnavailableException("위치를 읽는 사이 토픽이 바뀌었습니다: " + settings.topic());
        }
        return new Snapshot(SourceLogs.of(settings.topic(), before.topicId()), partitions.stream()
                .map(p -> new PartitionRange(p.partition(), starts.get(p), ends.get(p)))
                .toList());
    }

    private TopicDescription describe(Admin admin, Deadline deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        TopicDescription description = admin
                .describeTopics(List.of(settings.topic()), new DescribeTopicsOptions().timeoutMs(millis(deadline)))
                .allTopicNames()
                .get(millis(deadline), TimeUnit.MILLISECONDS)
                .get(settings.topic());
        if (description == null || Uuid.ZERO_UUID.equals(description.topicId())) {
            throw new LogPositionsUnavailableException("토픽 ID를 읽지 못했습니다: " + settings.topic());
        }
        return description;
    }

    private static Map<TopicPartition, Long> offsets(Admin admin, List<TopicPartition> partitions, OffsetSpec spec,
            Deadline deadline) throws InterruptedException, ExecutionException, TimeoutException {
        Map<TopicPartition, OffsetSpec> request = partitions.stream()
                .collect(Collectors.toMap(Function.identity(), partition -> spec));
        Map<TopicPartition, ListOffsetsResultInfo> found = admin
                .listOffsets(request, new ListOffsetsOptions().timeoutMs(millis(deadline)))
                .all()
                .get(millis(deadline), TimeUnit.MILLISECONDS);
        return partitions.stream()
                .collect(Collectors.toMap(Function.identity(), partition -> found.get(partition).offset()));
    }

    // 호출마다 전체 제한에서 남은 시간만 쓴다
    private static int millis(Deadline deadline) {
        return (int) Math.max(1, deadline.remaining().toMillis());
    }

    private LogPositionsUnavailableException unavailable(Exception cause) {
        return new LogPositionsUnavailableException("토픽의 위치를 읽지 못했습니다: " + settings.topic(), cause);
    }
}
