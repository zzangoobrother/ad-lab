package com.adlab.shared;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** {@link ConditionalOnRole}의 판정. 오타로 역할이 조용히 꺼지지 않도록 모르는 이름은 기동을 실패시킨다. */
class OnRoleCondition implements Condition {

    private static final String PROPERTY = "adlab.roles";
    private static final Set<String> KNOWN_ROLES = Set.of("serving", "collector", "worker");

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        Map<String, Object> attributes = metadata.getAnnotationAttributes(ConditionalOnRole.class.getName());
        Set<String> enabled = enabledRoles(context.getEnvironment());
        return Arrays.stream((String[]) attributes.get("value")).anyMatch(enabled::contains);
    }

    private static Set<String> enabledRoles(Environment environment) {
        Set<String> roles = Binder.get(environment)
                .bind(PROPERTY, Bindable.setOf(String.class))
                .orElse(environment.containsProperty(PROPERTY) ? Set.of() : KNOWN_ROLES);
        if (roles.isEmpty() || !KNOWN_ROLES.containsAll(roles)) {
            throw new IllegalStateException(
                    PROPERTY + "에는 " + KNOWN_ROLES + " 중 하나 이상을 적어야 합니다: " + roles);
        }
        return roles;
    }
}
