package com.adlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 광고 결정, 이벤트 수집, 과금 처리를 담는 단일 애플리케이션. */
@SpringBootApplication
public class AdLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(AdLabApplication.class, args);
    }
}
