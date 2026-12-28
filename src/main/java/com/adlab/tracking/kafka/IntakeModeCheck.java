package com.adlab.tracking.kafka;

import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * {@code adlab.intake}의 값을 확인한다. 조건부 빈만으로는 오타가 났을 때 수락 빈이 없는 채로 뜰 수 있다.
 */
@Component
class IntakeModeCheck {

    IntakeModeCheck(Environment environment) {
        String mode = environment.getProperty("adlab.intake", "kafka");
        if (!mode.equalsIgnoreCase("kafka") && !mode.equalsIgnoreCase("sync")) {
            throw new IllegalStateException("adlab.intake는 sync나 kafka여야 합니다: " + mode);
        }
    }
}
