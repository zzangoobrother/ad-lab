package com.adlab.serving.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class AdSelectorTest {

    private static final SlotLimits TWO_IN_SIXTY = new SlotLimits(2, 60);

    @Test
    @DisplayName("60초 2개 구간에는 30초 광고 두 개가 모두 들어간다")
    void selectsTwoThirtySecondAds() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(candidate("cr-a", 1, 100, 30), candidate("cr-b", 1, 100, 30)), TWO_IN_SIXTY);

        assertThat(selected).extracting(SelectedAd::slotIndex).containsExactly(0, 1);
        assertThat(creativeIds(selected)).containsExactly("cr-a", "cr-b");
    }

    @Test
    @DisplayName("45초 뒤의 30초는 남은 시간을 넘어 45초만 고른다")
    void rejectsAdExceedingRemainingDuration() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(candidate("cr-long", 2, 100, 45), candidate("cr-short", 1, 100, 30)), TWO_IN_SIXTY);

        assertThat(creativeIds(selected)).containsExactly("cr-long");
    }

    @Test
    @DisplayName("앞 후보가 길어 못 들어가면 다음 후보를 본다")
    void skipsTooLongCandidateAndContinues() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(
                        candidate("cr-first", 3, 100, 45),
                        candidate("cr-long", 2, 100, 30),
                        candidate("cr-fit", 1, 100, 15)),
                TWO_IN_SIXTY);

        assertThat(creativeIds(selected)).containsExactly("cr-first", "cr-fit");
        assertThat(selected).extracting(SelectedAd::slotIndex).containsExactly(0, 1);
    }

    @Test
    @DisplayName("priority 내림차순, CPM 내림차순, creativeId 오름차순이며 입력 순서와 무관하다")
    void ordersByPriorityCpmAndCreativeId() {
        List<Candidate> candidates = new ArrayList<>(List.of(
                candidate("cr-z", 2, 100, 10),
                candidate("cr-y", 1, 900, 10),
                candidate("cr-B", 1, 500, 10),
                candidate("cr-a", 1, 500, 10),
                candidate("cr_A", 1, 500, 10)));
        Random random = new Random(7);

        for (int i = 0; i < 20; i++) {
            Collections.shuffle(candidates, random);

            assertThat(creativeIds(AdSelector.select(candidates, new SlotLimits(5, 60))))
                    .containsExactly("cr-z", "cr-y", "cr-B", "cr-a", "cr_A");
        }
    }

    @Test
    @DisplayName("영상 주소가 달라도 소재 ID가 같으면 한 번만 고른다")
    void selectsSameCreativeOnce() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(
                        new Candidate("cmp-1", 1, "cr-a", 2, 100, 15, "first.mp4"),
                        new Candidate("cmp-1", 1, "cr-a", 2, 100, 15, "second.mp4"),
                        candidate("cr-b", 1, 100, 15)),
                TWO_IN_SIXTY);

        assertThat(creativeIds(selected)).containsExactly("cr-a", "cr-b");
    }

    @Test
    @DisplayName("소재 ID가 달라도 영상이 같으면 한 번만 고르고 다음 후보를 본다")
    void selectsSameMediaOnce() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(
                        new Candidate("cmp-1", 1, "cr-a", 3, 100, 15, "same.mp4"),
                        new Candidate("cmp-2", 1, "cr-b", 2, 100, 15, "same.mp4"),
                        candidate("cr-c", 1, 100, 15)),
                TWO_IN_SIXTY);

        assertThat(creativeIds(selected)).containsExactly("cr-a", "cr-c");
    }

    @Test
    @DisplayName("광고 수 상한을 넘겨 고르지 않는다")
    void respectsMaxAds() {
        List<SelectedAd> selected = AdSelector.select(
                List.of(candidate("cr-a", 1, 100, 10), candidate("cr-b", 1, 100, 10)), new SlotLimits(1, 60));

        assertThat(creativeIds(selected)).containsExactly("cr-a");
    }

    @Test
    @DisplayName("후보가 없거나 남은 자리나 시간이 없으면 아무것도 고르지 않는다")
    void selectsNothingWithoutCandidatesOrRoom() {
        List<Candidate> one = List.of(candidate("cr-a", 1, 100, 10));

        assertThat(AdSelector.select(List.of(), TWO_IN_SIXTY)).isEmpty();
        assertThat(AdSelector.select(one, new SlotLimits(0, 60))).isEmpty();
        assertThat(AdSelector.select(one, new SlotLimits(2, 0))).isEmpty();
    }

    @Test
    @DisplayName("상한은 요청값과 지면 상한 중 작은 값이다")
    void takesSmallerOfRequestAndPlacement() {
        Placement placement = new Placement(
                "pl-1", Placement.ContentType.LIVE, Set.of(), 2, 60, Placement.Fallback.SLATE);

        assertThat(SlotLimits.of(1, 90, placement)).isEqualTo(new SlotLimits(1, 60));
        assertThat(SlotLimits.of(5, 30, placement)).isEqualTo(new SlotLimits(2, 30));
    }

    @Test
    @DisplayName("지면의 빈 기기 목록은 모든 기기를 허용한다")
    void allowsEveryDeviceWhenDeviceTypesEmpty() {
        Placement all = new Placement(
                "pl-1", Placement.ContentType.VOD, Set.of(), 1, 30, Placement.Fallback.SKIP);
        Placement tvOnly = new Placement(
                "pl-2", Placement.ContentType.VOD, Set.of("CTV"), 1, 30, Placement.Fallback.SKIP);

        assertThat(all.allowsDevice("MOBILE")).isTrue();
        assertThat(tvOnly.allowsDevice("CTV")).isTrue();
        assertThat(tvOnly.allowsDevice("MOBILE")).isFalse();
    }

    private static Candidate candidate(String creativeId, int priority, long cpmKrw, int durationSec) {
        return new Candidate(
                "cmp-" + creativeId, 1, creativeId, priority, cpmKrw, durationSec, creativeId + ".mp4");
    }

    private static List<String> creativeIds(List<SelectedAd> selected) {
        return selected.stream().map(ad -> ad.candidate().creativeId()).toList();
    }
}
