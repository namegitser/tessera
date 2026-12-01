plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.spring)
    alias(libs.plugins.spring.boot)
    alias(libs.plugins.ktlint)
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.spring.boot.starter.webmvc)
    implementation(libs.spring.boot.starter.actuator)
    implementation(libs.kotlin.reflect)
    implementation(libs.jackson.module.kotlin)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.flyway)
    implementation(libs.spring.boot.starter.restclient)
    implementation(libs.flyway.postgresql)
    implementation(libs.kafka.clients)
    // Confluent pulls its own kafka-clients fork ("8.3.3-ccs"); use Apache's from the Spring BOM.
    implementation(libs.kafka.avro.serializer) { exclude(group = "org.apache.kafka", module = "kafka-clients") }
    runtimeOnly(libs.postgresql)

    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.wiremock)
    testImplementation(libs.jqwik)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// The relay reads contracts/avro/reference/security_state.v1.avsc from the classpath: the same
// file the contract test checks, never a copy that could drift.
sourceSets { main { resources.srcDir(rootDir.resolve("contracts/avro")) } }

kotlin {
    compilerOptions { freeCompilerArgs.addAll("-Xjsr305=strict", "-Xannotation-default-target=param-property") }
}

// Run the JVM in UTC (docs/conventions.md). Without this the laptop's zone leaks into the
// Postgres session; e.g. "Asia/Calcutta" is rejected by the server and the connection fails.
val utc = "-Duser.timezone=UTC"

tasks.test {
    useJUnitPlatform()
    jvmArgs(utc)
}

tasks.named<org.springframework.boot.gradle.tasks.run.BootRun>("bootRun") { jvmArgs(utc) }
