package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.adlab.tracking.application.IntakeOverloadedException;
import com.adlab.tracking.application.IntakeUnavailableException;
import com.adlab.tracking.domain.AcceptedEvent;
import com.adlab.tracking.domain.AdEventType;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.support.SendResult;

/** 보내기를 흉내 내어 대기 시간, 대기 수, 인터럽트를 확인한다. */
@Timeout(20)
class KafkaEventIntakeTest {

    private final AcceptedEvent event = new AcceptedEvent(1, "pub-1", "e-1", "imp-1", AdEventType.IMPRESSION,
            Instant.parse("2027-01-05T03:00:03Z"), Instant.parse("2027-01-05T03:00:04Z"));

    @SuppressWarnings("unchecked")
    private final KafkaOperations<String, byte[]> kafka = mock(KafkaOperations.class);

    private KafkaEventIntake intake(int maxPending) {
        return new KafkaEventIntake(kafka, new AcceptedEventCodec(), "topic-x", maxPending);
    }

    private void sendReturns(CompletableFuture<SendResult<String, byte[]>> future) {
        when(kafka.send(eq("topic-x"), eq("imp-1"), any(byte[].class))).thenReturn(future);
    }

    @Test
    @DisplayName("broker 확인을 받으면 반환하고 허가를 돌려준다")
    void returnsOnAck() {
        sendReturns(CompletableFuture.completedFuture(null));
        KafkaEventIntake intake = intake(1);

        intake.accept(event);
        intake.accept(event);

        assertThat(intake.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("500ms 안에 확인이 없으면 IntakeUnavailableException이고, 늦게 완료돼도 허가는 한 번만 돌아온다")
    void timesOut() {
        CompletableFuture<SendResult<String, byte[]>> never = new CompletableFuture<>();
        sendReturns(never);
        KafkaEventIntake intake = intake(2);

        long started = System.nanoTime();
        assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeUnavailableException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .isBetween(Duration.ofMillis(450), Duration.ofMillis(900));

        never.complete(null);
        assertThat(intake.availablePermits()).isEqualTo(2);
    }

    @Test
    @DisplayName("send가 막힌 시간도 전체 500ms에 넣는다")
    void countsBlockedSendTime() {
        when(kafka.send(eq("topic-x"), eq("imp-1"), any(byte[].class))).thenAnswer(call -> {
            Thread.sleep(400);
            return new CompletableFuture<>();
        });

        long started = System.nanoTime();
        assertThatThrownBy(() -> intake(1).accept(event)).isInstanceOf(IntakeUnavailableException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(800));
    }

    @Test
    @DisplayName("send가 500ms를 넘겨 반환해도 이미 성공한 전송이면 수락하고 허가를 돌려준다")
    void acceptsCompletedSendAfterBudget() {
        when(kafka.send(eq("topic-x"), eq("imp-1"), any(byte[].class))).thenAnswer(call -> {
            Thread.sleep(600);
            return CompletableFuture.completedFuture(null);
        });
        KafkaEventIntake intake = intake(1);

        long started = System.nanoTime();
        intake.accept(event);

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isGreaterThan(Duration.ofMillis(500));
        assertThat(intake.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("send 예외와 실패한 전송은 IntakeUnavailableException이고 허가를 돌려준다")
    void reportsFailures() {
        KafkaEventIntake intake = intake(1);
        sendReturns(CompletableFuture.failedFuture(new IllegalStateException("broker")));
        assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeUnavailableException.class);

        when(kafka.send(eq("topic-x"), eq("imp-1"), any(byte[].class))).thenThrow(new IllegalStateException("send"));
        assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeUnavailableException.class);

        assertThat(intake.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("대기 수가 한도를 넘으면 보내지 않고 IntakeOverloadedException이다")
    void rejectsWhenOverloaded() throws Exception {
        CountDownLatch sending = new CountDownLatch(1);
        CompletableFuture<SendResult<String, byte[]>> pending = new CompletableFuture<>();
        when(kafka.send(eq("topic-x"), eq("imp-1"), any(byte[].class))).thenAnswer(call -> {
            sending.countDown();
            return pending;
        });
        KafkaEventIntake intake = intake(1);

        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<?> first = executor.submit(() -> intake.accept(event));
            assertThat(sending.await(5, TimeUnit.SECONDS)).isTrue();

            assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeOverloadedException.class);
            pending.complete(null);
            first.get(5, TimeUnit.SECONDS);
        }
        assertThat(intake.availablePermits()).isEqualTo(1);
    }

    @Test
    @DisplayName("인터럽트되면 IntakeUnavailableException이고 인터럽트 상태를 되살린다")
    void restoresInterrupt() {
        sendReturns(new CompletableFuture<>());
        KafkaEventIntake intake = intake(1);

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> intake.accept(event)).isInstanceOf(IntakeUnavailableException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThat(intake.availablePermits()).isEqualTo(1);
    }
}
