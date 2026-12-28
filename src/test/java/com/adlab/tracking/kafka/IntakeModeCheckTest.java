package com.adlab.tracking.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class IntakeModeCheckTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(IntakeModeCheck.class);

    @Test
    @DisplayName("adlab.intake는 sync와 kafka만 받고 다른 값이면 기동에 실패한다")
    void rejectsUnknownMode() {
        runner.run(context -> assertThat(context).hasNotFailed());
        runner.withPropertyValues("adlab.intake=sync").run(context -> assertThat(context).hasNotFailed());
        runner.withPropertyValues("adlab.intake=kafka").run(context -> assertThat(context).hasNotFailed());
        runner.withPropertyValues("adlab.intake=kakfa").run(context -> assertThat(context).hasFailed());
        runner.withPropertyValues("adlab.intake=").run(context -> assertThat(context).hasFailed());
    }
}
