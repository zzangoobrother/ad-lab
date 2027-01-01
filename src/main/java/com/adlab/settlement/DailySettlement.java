package com.adlab.settlement;

import com.adlab.billing.BusinessCalendar;
import com.adlab.settlement.ReviewDetails.LostMessages;
import com.adlab.settlement.SettlementHeldException.PartitionCount;
import com.adlab.settlement.SettlementHeldException.Unprocessed;
import com.adlab.settlement.SettlementRepository.Assigned;
import com.adlab.settlement.SettlementRepository.Cutoff;
import com.adlab.settlement.SettlementRepository.IssueSummary;
import com.adlab.settlement.SettlementRepository.Latest;
import com.adlab.settlement.SettlementRepository.Pending;
import com.adlab.settlement.SettlementRepository.Range;
import com.adlab.settlement.SettlementRepository.ReceiptCount;
import com.adlab.shared.ConditionalOnRole;
import com.adlab.shared.Deadline;
import com.adlab.tracking.application.LogPositions;
import com.adlab.tracking.application.LogPositionsUnavailableException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 하루치 원장을 확정한다. 확정은 한 트랜잭션이라 중간에 죽으면 아무것도 남지 않고, 몇 번을 불러도 정산은 하나다.
 */
@Component
@ConditionalOnRole("worker")
@EnableConfigurationProperties(SettlementProperties.class)
public class DailySettlement {

    private static final int MAX_RETRIES = 3;
    private static final Duration CATCH_UP_INTERVAL = Duration.ofMillis(500);
    private static final String QUERY_CANCELED = "57014";
    private static final String LOCK_NOT_AVAILABLE = "55P03";

    private final SettlementRepository repository;
    private final LogPositions logPositions;
    private final SettlementProperties properties;
    private final Clock clock;
    private final TransactionTemplate counting;
    private final TransactionTemplate finalization;
    private final TransactionTemplate viewing;

    DailySettlement(SettlementRepository repository, LogPositions logPositions, SettlementProperties properties,
            Clock clock, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.logPositions = logPositions;
        this.properties = properties;
        this.clock = clock;
        this.counting = new TransactionTemplate(transactionManager);
        this.finalization = new TransactionTemplate(transactionManager);
        this.finalization.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.viewing = new TransactionTemplate(transactionManager);
        this.viewing.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.viewing.setReadOnly(true);
    }

    /** 날짜의 현황. 확정 전이면 한 스냅샷에서 계산하며 아무것도 저장하지 않는다. */
    public DailyView view(LocalDate date) {
        requireNoTransaction();
        return viewing.execute(status -> {
            // 원장과 수신 기록을 많이 읽을 수 있다
            repository.extendNetworkTimeout(properties.socketTimeout());
            Optional<Statement> stored = repository.findStatement(date);
            if (stored.isPresent()) {
                return new DailyView.Finalized(stored.get());
            }
            Pending pending = repository.sumPending(date);
            // 토큰은 쓰지 않는다. 마감과 같은 조건으로 센다
            IssueSummary issues = repository.summarizeIssues(date, "", List.of(), List.of());
            long total = Math.addExact(pending.charges().milliKrw(), pending.adjustments().milliKrw());
            long krw = toKrw(total);
            return new DailyView.Provisional(date, pending.charges(), pending.adjustments(),
                    total, krw, total - krw * 1000,
                    new Statement.Unresolved(issues.count(), issues.estimatedMilliKrw(), issues.unknownAmountCount()),
                    pending.unsettledEarlier(), repository.countIssues(date));
        });
    }

    /**
     * 이미 확정한 날짜면 저장한 결과를 돌려준다.
     *
     * @param review 보류를 확인한 입력. 없으면 {@code null}
     * @throws SettlementHeldException 마감을 보류했을 때
     * @throws LogPositionsUnavailableException 로그의 기준 위치를 믿을 수 없을 때
     */
    public Statement finalizeDay(LocalDate date, Review review) {
        requireNoTransaction();
        Optional<Statement> stored = repository.findStatement(date);
        if (stored.isPresent()) {
            return stored.get();
        }
        Instant closableAt = BusinessCalendar.closableAt(date);
        if (clock.instant().isBefore(closableAt)) {
            throw SettlementHeldException.tooEarly(closableAt);
        }
        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            Optional<Latest> previous = repository.findLatest();
            // 직전 정산을 읽기 전에 이 날짜가 확정됐으면 순서 판정에 걸리지 않게 여기서 돌려준다
            stored = repository.findStatement(date);
            if (stored.isPresent()) {
                return stored.get();
            }
            requireNext(date, previous);
            // 직전 정산을 위치보다 먼저 읽는다. 그러면 끝 offset이 기준 위치보다 작은 것은 되감긴 경우뿐이다
            LogPositions.Snapshot positions = logPositions.read();
            List<Range> ranges = ranges(positions, previous);
            awaitProcessed(positions.sourceLog(), ranges);
            Optional<Statement> finalized = finalization.execute(status -> {
                Optional<Statement> result = confirm(date, review, positions.sourceLog(), ranges, previous);
                if (result.isEmpty()) {
                    status.setRollbackOnly();
                }
                return result;
            });
            if (finalized.isPresent()) {
                return finalized.get();
            }
        }
        throw SettlementHeldException.inProgress();
    }

    // 바깥 트랜잭션에 참여하면 REPEATABLE READ가 적용되지 않고 잠그기 전에 스냅샷이 굳을 수 있다
    private static void requireNoTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("트랜잭션 밖에서 불러야 합니다");
        }
    }

    private void requireNext(LocalDate date, Optional<Latest> latest) {
        Optional<LocalDate> next = latest.isPresent()
                ? latest.map(found -> found.date().plusDays(1))
                : findEarliestBusinessDate();
        if (next.isPresent() && !next.get().equals(date)) {
            throw SettlementHeldException.outOfOrder(next.get());
        }
    }

    // 원장 전체를 읽으므로 기본 네트워크 시간 제한으로는 큰 원장의 첫 마감이 늘 끊긴다.
    // 확정 트랜잭션 안에서 부르면 그 트랜잭션에 참여한다
    private Optional<LocalDate> findEarliestBusinessDate() {
        return counting.execute(status -> {
            repository.extendNetworkTimeout(properties.socketTimeout());
            return repository.findEarliestBusinessDate();
        });
    }

    // 첫 마감, 새 토픽, 추가된 파티션은 0부터 센다. 로그의 시작부터 세면 그 앞에서 지워진 메시지가 드러나지 않는다
    private static List<Range> ranges(LogPositions.Snapshot positions, Optional<Latest> previous) {
        Map<Integer, Long> bases = previous
                .filter(latest -> latest.sourceLog().equals(positions.sourceLog()))
                .map(Latest::nextOffsets)
                .orElse(Map.of());
        return positions.partitions().stream().map(partition -> {
            long base = bases.getOrDefault(partition.partition(), 0L);
            if (partition.end() < base) {
                throw new LogPositionsUnavailableException("로그의 끝이 지난 기준 위치보다 앞입니다: partition "
                        + partition.partition() + ", 끝 " + partition.end() + ", 기준 " + base);
            }
            return new Range(partition.partition(), base, partition.start(), partition.end());
        }).toList();
    }

    // 운영 중에는 처리 중인 메시지가 늘 조금 있으므로 한 번만 보지 않고 기다린다
    private void awaitProcessed(String sourceLog, List<Range> ranges) {
        Deadline deadline = Deadline.after(properties.catchUpTimeout());
        Unprocessed last = new Unprocessed(false, List.of());
        while (true) {
            try {
                List<PartitionCount> waiting = counting.execute(status -> {
                    repository.extendNetworkTimeout(properties.socketTimeout());
                    repository.applyStatementTimeout(deadline.remaining());
                    return waiting(repository.countReceipts(sourceLog, ranges));
                });
                if (waiting.isEmpty()) {
                    return;
                }
                last = new Unprocessed(true, waiting);
            } catch (DataAccessException e) {
                if (!hasSqlState(e, QUERY_CANCELED)) {
                    throw e;
                }
                throw SettlementHeldException.unprocessed(last);
            }
            if (deadline.expired()) {
                throw SettlementHeldException.unprocessed(last);
            }
            try {
                Duration remaining = deadline.remaining();
                Thread.sleep(remaining.compareTo(CATCH_UP_INTERVAL) < 0 ? remaining : CATCH_UP_INTERVAL);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw SettlementHeldException.unprocessed(last);
            }
        }
    }

    private static List<PartitionCount> waiting(List<ReceiptCount> counts) {
        return counts.stream()
                .filter(count -> count.waiting() > 0)
                .map(count -> new PartitionCount(count.partition(), count.waiting()))
                .toList();
    }

    /**
     * 확정 트랜잭션. 잠그기 전에는 조회하지 않는다. 첫 조회에서 스냅샷이 정해진다.
     *
     * @return 들고 있는 기준 위치가 오래돼 처음부터 다시 해야 하면 빈 값
     */
    private Optional<Statement> confirm(LocalDate date, Review review, String sourceLog, List<Range> ranges,
            Optional<Latest> previous) {
        repository.extendNetworkTimeout(properties.socketTimeout());
        repository.applyFinalizeSettings(properties.lockTimeout());
        try {
            repository.lockStatements();
        } catch (DataAccessException e) {
            if (!hasSqlState(e, LOCK_NOT_AVAILABLE)) {
                throw e;
            }
            throw SettlementHeldException.inProgress();
        }
        Optional<Statement> stored = repository.findStatement(date);
        if (stored.isPresent()) {
            return stored;
        }
        Optional<Latest> latest = repository.findLatest();
        requireNext(date, latest);
        if (!Objects.equals(latest.map(Latest::date), previous.map(Latest::date))) {
            return Optional.empty();
        }

        List<ReceiptCount> counts = repository.countReceipts(sourceLog, ranges);
        List<PartitionCount> waiting = waiting(counts);
        if (!waiting.isEmpty()) {
            throw SettlementHeldException.unprocessed(new Unprocessed(true, waiting));
        }

        List<String> replaced = latest.isPresent()
                ? latest.map(Latest::sourceLog).filter(last -> !last.equals(sourceLog)).stream().toList()
                : repository.findOtherSourceLogs(sourceLog);
        List<LostMessages> lostMessages = counts.stream()
                .filter(count -> count.lost() > 0)
                .map(count -> new LostMessages(count.partition(), count.lost()))
                .toList();
        IssueSummary issues = repository.summarizeIssues(date, sourceLog, replaced, lostMessages);
        requireReview(date, review, issues, lostMessages, replaced);

        Assigned assigned = repository.assign(date);
        repository.insertStatement(sourceLog,
                statement(date, assigned, issues, replaced, review == null ? null : review.note()));
        Map<Integer, Long> lost = counts.stream()
                .collect(Collectors.toMap(ReceiptCount::partition, ReceiptCount::lost));
        repository.insertCutoffs(date, sourceLog, ranges.stream()
                .map(range -> new Cutoff(range.partition(), range.end(), lost.get(range.partition())))
                .toList());
        if (issues.count() > 0) {
            repository.insertIssues(date);
        }
        // 저장한 행을 다시 읽어 처음 응답과 나중 응답을 같게 한다
        return repository.findStatement(date);
    }

    // 토큰을 보냈으면 확인할 것이 없어졌어도 지금 토큰과 같아야 한다. 사람이 본 것과 달라졌기 때문이다
    private void requireReview(LocalDate date, Review review, IssueSummary issues, List<LostMessages> lostMessages,
            List<String> replaced) {
        boolean held = review == null
                ? issues.reviewableCount() > 0 || !lostMessages.isEmpty() || !replaced.isEmpty()
                : !review.token().equals(issues.reviewToken());
        if (held) {
            throw SettlementHeldException.reviewRequired(new ReviewDetails(issues.reviewToken(),
                    repository.countIssues(date), issues.estimatedMilliKrw(), issues.unknownAmountCount(),
                    lostMessages, replaced));
        }
    }

    private Statement statement(LocalDate date, Assigned assigned, IssueSummary issues, List<String> replaced,
            String reviewNote) {
        long total = Math.addExact(
                Math.addExact(assigned.charges().milliKrw(), assigned.lateCharges().milliKrw()),
                assigned.adjustments().milliKrw());
        long krw = toKrw(total);
        return new Statement(date, assigned.charges(), assigned.lateCharges(), assigned.adjustments(),
                total, krw, total - krw * 1000,
                new Statement.Unresolved(issues.count(), issues.estimatedMilliKrw(), issues.unknownAmountCount()),
                0, replaced, reviewNote,
                clock.instant().truncatedTo(ChronoUnit.MICROS));
    }

    // 원 단위 반올림은 최종 합계에 한 번만 한다. HALF_UP은 음수를 0에서 먼 쪽으로 보낸다
    private static long toKrw(long milliKrw) {
        return BigDecimal.valueOf(milliKrw, 3).setScale(0, RoundingMode.HALF_UP).longValueExact();
    }

    private static boolean hasSqlState(Throwable failure, String state) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && state.equals(sql.getSQLState())) {
                return true;
            }
        }
        return false;
    }
}
