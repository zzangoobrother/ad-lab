package com.adlab.shared;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

class ConditionalOnRoleTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(WorkerOnly.class);

    @Test
    @DisplayName("설정이 없으면 모든 역할이 켜진다")
    void enablesAllRolesByDefault() {
        runner.run(context -> assertThat(context).hasBean("workerBean"));
    }

    @Test
    @DisplayName("목록에 있는 역할의 빈만 만든다")
    void createsBeansOfEnabledRoles() {
        runner.withPropertyValues("adlab.roles=serving, worker")
                .run(context -> assertThat(context).hasBean("workerBean"));
        runner.withPropertyValues("adlab.roles=serving,collector")
                .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean("workerBean"));
    }

    @Test
    @DisplayName("모르는 역할 이름이나 빈 목록이면 기동에 실패한다")
    void failsOnUnknownRole() {
        runner.withPropertyValues("adlab.roles=worker,wroker")
                .run(context -> assertThat(context).hasFailed());
        runner.withPropertyValues("adlab.roles=")
                .run(context -> assertThat(context).hasFailed());
    }

    @Test
    @DisplayName("역할을 여러 개 적으면 하나만 켜져 있어도 빈을 만든다")
    void matchesAnyRole() {
        runner.withPropertyValues("adlab.roles=collector")
                .run(context -> assertThat(context).hasBean("eitherBean").doesNotHaveBean("workerBean"));
        runner.withPropertyValues("adlab.roles=worker")
                .run(context -> assertThat(context).hasBean("eitherBean").hasBean("workerBean"));
        runner.withPropertyValues("adlab.roles=serving")
                .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean("eitherBean"));
    }

    @Configuration(proxyBeanMethods = false)
    static class WorkerOnly {

        @Bean
        @ConditionalOnRole({"collector", "worker"})
        String eitherBean() {
            return "either";
        }

        @Bean
        @ConditionalOnRole("worker")
        String workerBean() {
            return "worker";
        }
    }
}
