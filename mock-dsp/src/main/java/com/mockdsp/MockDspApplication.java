package com.mockdsp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 장애를 주입할 수 있는 가짜 DSP 서버. */
@SpringBootApplication
public class MockDspApplication {

    public static void main(String[] args) {
        SpringApplication.run(MockDspApplication.class, args);
    }
}
