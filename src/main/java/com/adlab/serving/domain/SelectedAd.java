package com.adlab.serving.domain;

/** 선택한 광고와 구간 안의 순서(0부터). */
public record SelectedAd(int slotIndex, Candidate candidate) {
}
