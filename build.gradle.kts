plugins {
    java
    id("org.springframework.boot") version "4.2.0"
}

group = "com.adlab"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

// Spring Boot BOM에 없는 Resilience4j 버전 (Spring Boot 스타터는 쓰지 않는다)
val resilience4jVersion = "2.4.0"

repositories {
    mavenCentral()
}

dependencies {
    // Spring Boot BOM으로 버전 관리 (Kafka, Flyway, PostgreSQL 드라이버, Testcontainers 포함)
    implementation(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))
    testImplementation(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))

    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.flywaydb:flyway-database-postgresql")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("io.github.resilience4j:resilience4j-circuitbreaker:$resilience4jVersion")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testImplementation("org.springframework.boot:spring-boot-starter-jdbc-test")
    testImplementation("org.springframework.boot:spring-boot-starter-kafka-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<Test> {
    useJUnitPlatform()
}

// DSP 통합 테스트는 실제 mock-dsp jar를 별도 프로세스로 띄운다
tasks.named<Test>("test") {
    dependsOn(":mock-dsp:bootJar")
    val mockDspJar = project(":mock-dsp").layout.buildDirectory.file("libs/mock-dsp.jar").get().asFile
    // Mock만 바뀌어도 테스트를 다시 실행한다
    inputs.file(mockDspJar).withPropertyName("mockDspJar").withPathSensitivity(PathSensitivity.RELATIVE)
    systemProperty("mock.dsp.jar", mockDspJar.absolutePath)
}
