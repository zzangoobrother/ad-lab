package com.adlab.shared;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** 붙인 {@code @RequestBody}는 {@link BodySizeLimit#MAX_BYTES}바이트까지만 읽는다. */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface LimitedBody {
}
