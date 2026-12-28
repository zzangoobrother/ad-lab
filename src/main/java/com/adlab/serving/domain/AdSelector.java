package com.adlab.serving.domain;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** 후보를 순위대로 보며 상한 안에서 광고를 고른다. */
public final class AdSelector {

    // CandidateRepository의 ORDER BY와 같은 순서여야 한다
    private static final Comparator<Candidate> RANKING = Comparator
            .comparingInt(Candidate::priority).reversed()
            .thenComparing(Comparator.comparingLong(Candidate::cpmKrw).reversed())
            .thenComparing(Candidate::creativeId);

    private AdSelector() {
    }

    /** 남은 시간보다 긴 후보는 건너뛰고 다음 후보를 본다. 소재 ID나 영상이 같은 광고는 한 번만 고른다. */
    public static List<SelectedAd> select(List<Candidate> candidates, SlotLimits limits) {
        List<SelectedAd> selected = new ArrayList<>();
        Set<String> creativeIds = new HashSet<>();
        Set<String> mediaRefs = new HashSet<>();
        int remainingSec = limits.maxDurationSec();
        for (Candidate candidate : candidates.stream().sorted(RANKING).toList()) {
            if (selected.size() >= limits.maxAds()) {
                break;
            }
            if (candidate.durationSec() > remainingSec || creativeIds.contains(candidate.creativeId())
                    || mediaRefs.contains(candidate.mediaRef())) {
                continue;
            }
            creativeIds.add(candidate.creativeId());
            mediaRefs.add(candidate.mediaRef());
            selected.add(new SelectedAd(selected.size(), candidate));
            remainingSec -= candidate.durationSec();
        }
        return List.copyOf(selected);
    }
}
