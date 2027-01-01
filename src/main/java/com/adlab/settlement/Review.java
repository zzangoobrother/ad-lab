package com.adlab.settlement;

/**
 * 보류한 마감을 확인했다는 입력.
 *
 * @param token 보류 응답에서 받은 값
 * @param note 확인 사유. 앞뒤 공백을 뺀 1~500자
 */
public record Review(String token, String note) {

    private static final int MAX_NOTE_LENGTH = 500;

    public Review {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("reviewToken이 필요합니다");
        }
        if (note == null) {
            throw new IllegalArgumentException("reviewNote가 필요합니다");
        }
        note = note.strip();
        // text 열은 NUL을 담지 못한다
        if (note.isEmpty() || note.codePointCount(0, note.length()) > MAX_NOTE_LENGTH || note.indexOf('\u0000') >= 0) {
            throw new IllegalArgumentException("reviewNote는 NUL 없이 1~" + MAX_NOTE_LENGTH + "자여야 합니다");
        }
    }
}
