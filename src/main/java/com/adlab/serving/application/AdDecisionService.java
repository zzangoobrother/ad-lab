package com.adlab.serving.application;

import com.adlab.serving.domain.AdSelector;
import com.adlab.serving.domain.AdSource;
import com.adlab.serving.domain.Candidate;
import com.adlab.serving.domain.DecidedAd;
import com.adlab.serving.domain.Decision;
import com.adlab.serving.domain.Outcome;
import com.adlab.serving.domain.Placement;
import com.adlab.serving.domain.SelectedAd;
import com.adlab.serving.domain.SlotLimits;
import com.adlab.serving.infrastructure.CandidateRepository;
import com.adlab.serving.infrastructure.DecisionRepository;
import com.adlab.serving.infrastructure.DecisionRepository.LockedCampaign;
import com.adlab.serving.infrastructure.DecisionRepository.LockedCreative;
import com.adlab.serving.infrastructure.PlacementRepository;
import com.adlab.shared.AdMetrics;
import com.adlab.shared.ApiException;
import com.adlab.shared.Deadline;
import com.adlab.shared.token.TrackingTokenCodec;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 광고를 고르고 결정 시점의 조건을 한 번만 저장한다.
 * 조회 트랜잭션, 외부 입찰(트랜잭션 밖), 커밋 트랜잭션 순서로 진행한다.
 */
@Service
@EnableConfigurationProperties(ServingProperties.class)
public class AdDecisionService {

    private static final Logger log = LoggerFactory.getLogger(AdDecisionService.class);
    private static final String PLACEMENT_CHANGED = "PLACEMENT_CHANGED";
    private static final ExternalBids NO_BIDS = new ExternalBids(List.of(), ExternalResult.NOT_CALLED);

    private final DecisionRepository decisions;
    private final PlacementRepository placements;
    private final CandidateRepository candidates;
    private final DecisionAdmission admission;
    private final ExternalBidder bidder;
    private final TrackingTokenCodec tokens;
    private final ServingProperties properties;
    private final Clock clock;
    private final TransactionTemplate transaction;
    private final AdMetrics metrics;

    AdDecisionService(DecisionRepository decisions, PlacementRepository placements, CandidateRepository candidates,
            DecisionAdmission admission, ObjectProvider<ExternalBidder> bidder, TrackingTokenCodec tokens,
            ServingProperties properties, Clock clock, PlatformTransactionManager transactionManager,
            AdMetrics metrics) {
        this.decisions = decisions;
        this.placements = placements;
        this.candidates = candidates;
        this.admission = admission;
        this.bidder = bidder.getIfAvailable(() -> ExternalBidder.NONE);
        this.tokens = tokens;
        this.properties = properties;
        this.clock = clock;
        this.transaction = new TransactionTemplate(transactionManager);
        this.metrics = metrics;
    }

    /**
     * 저장된 결정으로 응답을 만든다. 응답까지 예산 안에 만들지 못하면 503이다.
     *
     * @param responder 결정을 응답으로 바꾼다(추적 토큰 서명 포함)
     */
    public <T> T decide(DecisionCommand command, String requestId, Function<Decision, T> responder) {
        long started = System.nanoTime();
        Deadline deadline = Deadline.after(properties.budget());
        try {
            Decision decision = decide(command, requestId, deadline);
            T response = respond(decision, requestId, responder);
            // 커밋이나 서명이 늦게 끝났으면 결정은 남기고 광고는 돌려주지 않는다
            DecisionErrors.requireBudget(deadline);
            metrics.decision(decision.outcome().name(), decision.reason(), System.nanoTime() - started);
            return response;
        } catch (DataAccessException | TransactionException e) {
            throw failed(DecisionErrors.unavailable(e), started);
        } catch (ApiException e) {
            throw failed(e, started);
        } catch (RuntimeException e) {
            metrics.decision("error", "INTERNAL_ERROR", System.nanoTime() - started);
            throw e;
        }
    }

    private ApiException failed(ApiException error, long started) {
        metrics.decision("error", error.code(), System.nanoTime() - started);
        return error;
    }

    // 결정은 이미 저장됐으므로 실패해도 같은 요청으로 다시 받을 수 있게 503으로 알린다
    private static <T> T respond(Decision decision, String requestId, Function<Decision, T> responder) {
        try {
            return responder.apply(decision);
        } catch (RuntimeException e) {
            // 예외 메시지에는 무엇이 들어올지 모르므로 남기지 않는다
            log.error("응답 생성 실패 requestId={} decisionId={} keyId={} cause={}",
                    requestId, decision.decisionId(), decision.signingKeyId(), e.getClass().getName());
            throw DecisionErrors.unavailable(e);
        }
    }

    private Decision decide(DecisionCommand command, String requestId, Deadline deadline) {
        String fingerprint = command.fingerprint();
        Lookup lookup = lookup(command, deadline);
        if (lookup.existing() != null) {
            return replay(lookup.existing(), fingerprint);
        }
        Placement placement = validate(command, lookup.placement());
        Selection selection = select(command, placement, lookup.candidates());
        ExternalBids bids = bid(command, requestId, selection, deadline);
        Instant decidedAt = lookup.decidedAt();

        Committed committed = commit(command, fingerprint, decidedAt, selection, bids, false, deadline);
        if (committed.stale()) {
            // 조회한 조건이 바뀌었으므로 후보 조회부터 한 번만 다시 한다. 입찰은 다시 부르지 않는다
            lookup = lookup(command, deadline);
            if (lookup.existing() != null) {
                return replay(lookup.existing(), fingerprint);
            }
            // 지면이 바뀌어 요청이 맞지 않게 됐어도 400이 아니라 커밋 때 NO_FILL로 확정한다
            selection = select(command, lookup.placement().orElse(placement), lookup.candidates());
            decidedAt = lookup.decidedAt();
            committed = commit(command, fingerprint, decidedAt, selection, bids, true, deadline);
        }
        if (committed.decision() != null) {
            return committed.decision();
        }
        // 같은 키의 다른 요청이 먼저 저장했다
        Lookup winner = lookup(command, deadline);
        if (winner.existing() == null) {
            throw DecisionErrors.unavailable(null);
        }
        return replay(winner.existing(), fingerprint);
    }

    private Lookup lookup(DecisionCommand command, Deadline deadline) {
        return admission.run(deadline, () -> transaction.execute(status -> {
            decisions.applyTimeout(deadline);
            Optional<Decision> existing = decisions.find(command.sessionId(), command.breakId());
            if (existing.isPresent()) {
                return new Lookup(existing.get(), Optional.empty(), List.of(), null);
            }
            Instant decidedAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
            decisions.applyTimeout(deadline);
            Optional<Placement> placement = placements.find(command.placementId());
            decisions.applyTimeout(deadline);
            List<Candidate> eligible =
                    candidates.findEligible(command.placementId(), command.deviceType(), decidedAt);
            return new Lookup(null, placement, eligible, decidedAt);
        }));
    }

    private Decision replay(Decision stored, String fingerprint) {
        if (!stored.fingerprint().equals(fingerprint)) {
            throw DecisionErrors.conflict();
        }
        if (!clock.instant().isBefore(stored.playUntil())) {
            throw DecisionErrors.expired();
        }
        return stored;
    }

    private static Placement validate(DecisionCommand command, Optional<Placement> found) {
        Placement placement = found.orElseThrow(
                () -> DecisionErrors.badRequest("UNKNOWN_PLACEMENT", "알 수 없는 광고 지면입니다"));
        if (!matches(command, placement)) {
            throw DecisionErrors.badRequest("PLACEMENT_MISMATCH", "광고 지면이 허용하지 않는 기기나 콘텐츠 유형입니다");
        }
        return placement;
    }

    private static boolean matches(DecisionCommand command, Placement placement) {
        return placement.contentType() == command.contentType() && placement.allowsDevice(command.deviceType());
    }

    private static Selection select(DecisionCommand command, Placement placement, List<Candidate> eligible) {
        SlotLimits limits = SlotLimits.of(command.requestedAds(), command.breakDurationSec(), placement);
        return new Selection(placement, limits, AdSelector.select(eligible, limits));
    }

    private ExternalBids bid(DecisionCommand command, String requestId, Selection selection, Deadline deadline) {
        int slots = selection.limits().maxAds() - selection.direct().size();
        int remainingSec = selection.limits().maxDurationSec()
                - selection.direct().stream().mapToInt(ad -> ad.candidate().durationSec()).sum();
        if (slots <= 0 || remainingSec <= 0) {
            return NO_BIDS;
        }
        DecisionErrors.requireBudget(deadline);
        BidContext context = new BidContext(
                requestId, command.placementId(), command.deviceType(), slots, remainingSec);
        try {
            return bidder.bid(context, deadline.remaining());
        } catch (RuntimeException e) {
            // 입찰 실패가 직접 광고까지 막지 않게 한다
            log.warn("외부 입찰 실패 requestId={} cause={}", requestId, e.getClass().getName());
            return new ExternalBids(List.of(), ExternalResult.ERROR);
        }
    }

    /**
     * 지면, 캠페인, 소재를 잠가 다시 확인하고 최종 값으로 결정을 한 번 저장한다.
     *
     * @param lastAttempt 거짓이면 조건이 바뀌었을 때 저장하지 않고, 참이면 바뀐 광고를 빼고 저장한다
     */
    private Committed commit(DecisionCommand command, String fingerprint, Instant decidedAt, Selection selection,
            ExternalBids bids, boolean lastAttempt, Deadline deadline) {
        return admission.run(deadline, () -> transaction.execute(status -> {
            // 잠금 순서는 지면, 캠페인(ID 순), 소재(ID 순)로 고정한다
            decisions.applyTimeout(deadline);
            Optional<Placement> locked = decisions.lockPlacement(command.placementId());
            List<Candidate> picked = selection.direct().stream().map(SelectedAd::candidate).toList();
            decisions.applyTimeout(deadline);
            Map<String, LockedCampaign> campaigns =
                    decisions.lockCampaigns(picked.stream().map(Candidate::campaignId).distinct().toList());
            decisions.applyTimeout(deadline);
            Map<String, LockedCreative> creatives =
                    decisions.lockCreatives(picked.stream().map(Candidate::creativeId).toList());

            Placement placement = locked.orElse(selection.placement());
            SlotLimits limits = SlotLimits.of(command.requestedAds(), command.breakDurationSec(), placement);
            boolean placementChanged = locked.isEmpty() || !matches(command, placement)
                    || limits.maxAds() < selection.limits().maxAds()
                    || limits.maxDurationSec() < selection.limits().maxDurationSec();
            List<Candidate> valid = picked.stream()
                    .filter(candidate -> stillEligible(candidate, decidedAt,
                            campaigns.get(candidate.campaignId()), creatives.get(candidate.creativeId())))
                    .toList();
            if (!lastAttempt && (placementChanged || valid.size() < picked.size())) {
                status.setRollbackOnly();
                return new Committed(true, null);
            }

            List<DecidedAd> ads = placementChanged ? List.of() : assemble(valid, bids.ads(), limits);
            Decision decision =
                    decision(command, fingerprint, decidedAt, placement, limits, ads, bids.result(), placementChanged);
            decisions.applyTimeout(deadline);
            if (!decisions.insertDecision(decision)) {
                status.setRollbackOnly();
                return new Committed(false, null);
            }
            decisions.applyTimeout(deadline);
            decisions.insertAds(decision.decisionId(), ads);
            // 예산이 끝났으면 예외로 롤백한다
            DecisionErrors.requireBudget(deadline);
            return new Committed(false, decision);
        }));
    }

    private static boolean stillEligible(Candidate candidate, Instant decidedAt, LockedCampaign campaign,
            LockedCreative creative) {
        return campaign != null && creative != null
                && campaign.active()
                && campaign.version() == candidate.campaignVersion()
                && !campaign.startsAt().isAfter(decidedAt)
                && campaign.endsAt().isAfter(decidedAt)
                && creative.approved() && creative.enabled()
                && creative.campaignId().equals(candidate.campaignId())
                && creative.durationSec() == candidate.durationSec()
                && creative.mediaRef().equals(candidate.mediaRef());
    }

    /** 직접 광고 뒤에, 남은 자리와 시간에 들어가는 외부 광고를 붙인다. */
    private static List<DecidedAd> assemble(List<Candidate> direct, List<ExternalAd> external, SlotLimits limits) {
        List<DecidedAd> ads = new ArrayList<>();
        int remainingSec = limits.maxDurationSec();
        for (Candidate candidate : direct) {
            ads.add(new DecidedAd(newImpressionId(), ads.size(), AdSource.DIRECT, candidate.campaignId(),
                    candidate.creativeId(), candidate.cpmKrw(), candidate.mediaRef(), candidate.durationSec()));
            remainingSec -= candidate.durationSec();
        }
        Set<List<String>> creatives = new HashSet<>();
        Set<String> mediaRefs = direct.stream().map(Candidate::mediaRef).collect(Collectors.toCollection(HashSet::new));
        for (ExternalAd ad : external) {
            List<String> creative = List.of(ad.buyerId(), ad.creativeRef());
            if (ads.size() >= limits.maxAds() || ad.cpmKrw() <= 0 || ad.durationSec() <= 0
                    || ad.durationSec() > remainingSec
                    || creatives.contains(creative) || mediaRefs.contains(ad.mediaRef())) {
                continue;
            }
            creatives.add(creative);
            mediaRefs.add(ad.mediaRef());
            ads.add(new DecidedAd(newImpressionId(), ads.size(), AdSource.DSP, ad.buyerId(), ad.creativeRef(),
                    ad.cpmKrw(), ad.mediaRef(), ad.durationSec()));
            remainingSec -= ad.durationSec();
        }
        int totalSec = ads.stream().mapToInt(DecidedAd::durationSec).sum();
        if (ads.size() > limits.maxAds() || totalSec > limits.maxDurationSec()) {
            throw new IllegalStateException("결정한 광고가 지면 상한을 넘었습니다");
        }
        return ads;
    }

    private Decision decision(DecisionCommand command, String fingerprint, Instant decidedAt, Placement placement,
            SlotLimits limits, List<DecidedAd> ads, ExternalResult result, boolean placementChanged) {
        Outcome outcome = ads.isEmpty() ? Outcome.NO_FILL
                : ads.size() >= limits.maxAds() ? Outcome.FILLED : Outcome.PARTIAL;
        String reason;
        if (outcome == Outcome.FILLED) {
            reason = null;
        } else if (placementChanged) {
            reason = PLACEMENT_CHANGED;
        } else if (result == ExternalResult.NOT_CALLED || result == ExternalResult.BID) {
            // 입찰 광고를 버려 자리가 남은 경우도 DSP 실패가 아니라 후보 부족이다
            reason = ads.isEmpty() ? "NO_ELIGIBLE_AD" : "INSUFFICIENT_ELIGIBLE_ADS";
        } else {
            reason = "DSP_" + result.name();
        }
        // 남은 시간은 지면 상한이 아니라 요청한 구간 길이를 기준으로 해야 LIVE 구간 전체가 유지된다
        int remainingSec = command.breakDurationSec() - ads.stream().mapToInt(DecidedAd::durationSec).sum();
        return new Decision("dec-" + UUID.randomUUID(), command.sessionId(), command.breakId(), fingerprint,
                outcome, reason, decidedAt,
                decidedAt.plus(properties.playWindow()),
                decidedAt.plus(properties.receiveWindow()),
                remainingSec,
                remainingSec > 0 ? placement.fallback() : null,
                tokens.activeKeyId(),
                ads);
    }

    private static String newImpressionId() {
        return "imp-" + UUID.randomUUID();
    }

    private record Lookup(Decision existing, Optional<Placement> placement, List<Candidate> candidates,
            Instant decidedAt) {
    }

    private record Selection(Placement placement, SlotLimits limits, List<SelectedAd> direct) {
    }

    // stale이면 다시 시도하고, 아니면서 decision이 null이면 저장 경합에서 진 것이다
    private record Committed(boolean stale, Decision decision) {
    }
}
