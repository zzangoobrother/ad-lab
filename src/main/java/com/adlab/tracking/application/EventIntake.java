package com.adlab.tracking.application;

import com.adlab.tracking.domain.AcceptedEvent;

/** 이벤트 수락. 저장이 확실할 때만 반환한다. */
public interface EventIntake {

    /**
     * @throws IntakeUnavailableException 저장했는지 확실하지 않거나 저장할 수 없을 때(503)
     * @throws IntakeOverloadedException 대기 중인 요청이 너무 많아 받지 않을 때(429)
     */
    void accept(AcceptedEvent event);
}
