package com.adlab.serving.application;

/** 외부에서 받은 광고 하나. */
public record ExternalAd(String buyerId, String creativeRef, long cpmKrw, int durationSec, String mediaRef) {
}
