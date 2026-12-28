import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * 토픽 끝 offset과 그룹의 커밋 offset을 묻는 조회기. 표준 입력의 한 줄마다 "파티션:끝:커밋" 목록을 한 줄로 답한다.
 * kafka 명령줄 도구는 매번 JVM을 띄워 2초 가까이 걸리므로, AdminClient 하나를 계속 쓴다.
 * 사용: java -cp '<kafka-clients와 slf4j>/*' OffsetProbe.java <bootstrap> <topic> <group>
 */
public class OffsetProbe {

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String topic = args[1];
        String group = args[2];
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
                BufferedReader in = new BufferedReader(new InputStreamReader(System.in))) {
            while (in.readLine() != null) {
                try {
                    System.out.println(offsets(admin, topic, group));
                } catch (Exception e) {
                    System.out.println("ERROR " + e.getClass().getSimpleName());
                }
                System.out.flush();
            }
        }
    }

    private static String offsets(Admin admin, String topic, String group) throws Exception {
        List<TopicPartition> partitions = admin.describeTopics(List.of(topic)).allTopicNames()
                .get(10, TimeUnit.SECONDS).get(topic).partitions().stream()
                .map(info -> new TopicPartition(topic, info.partition()))
                .toList();
        var ends = admin.listOffsets(partitions.stream().collect(Collectors.toMap(p -> p, p -> OffsetSpec.latest())))
                .all().get(10, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        return partitions.stream()
                .map(p -> p.partition() + ":" + ends.get(p).offset() + ":"
                        + (committed.get(p) == null ? 0 : committed.get(p).offset()))
                .collect(Collectors.joining(" "));
    }
}
