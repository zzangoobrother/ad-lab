package com.adlab.shared;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.context.annotation.Conditional;

/**
 * {@code adlab.roles}에 적은 역할 중 하나라도 있을 때만 빈을 만든다. 설정이 없으면 모든 역할이 켜진다.
 * 역할은 {@code serving}, {@code collector}, {@code worker}다.
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Conditional(OnRoleCondition.class)
public @interface ConditionalOnRole {

    String[] value();
}
