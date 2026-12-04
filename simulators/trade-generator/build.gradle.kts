// Trade generator (blueprint §3.2: Java 21). Session 3A builds the pure core; the Kafka emitter
// and Spring Boot runner come in 3B.
plugins {
    java
    application
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

// The emitter reads contracts/avro/trading/trade_event.v1.avsc from the classpath: the same file
// the contract test checks, never a copy.
sourceSets { main { resources.srcDir(rootDir.resolve("contracts/avro")) } }

application {
    mainClass.set("io.tessera.tradegen.GenerateMain")
    // UTC for `run` AND the installed start script: the laptop's legacy zone name (Asia/Calcutta)
    // reaches Postgres through JDBC and the server rejects the connection (seen in S06 and S09).
    applicationDefaultJvmArgs = listOf("-Duser.timezone=UTC")
}

tasks.named<JavaExec>("run") {
    workingDir = rootDir // data/ and config paths are relative to the repository root
}

dependencies {
    implementation(platform(libs.spring.boot.bom)) // Jackson version
    implementation("tools.jackson.dataformat:jackson-dataformat-yaml")
    implementation("org.flywaydb:flyway-core") // sim.fault_log schema
    implementation(libs.flyway.postgresql)
    implementation(libs.postgresql)
    implementation(libs.kafka.clients)
    // Confluent pulls its own kafka-clients fork ("-ccs"); use Apache's from the Spring BOM.
    implementation(libs.kafka.avro.serializer) { exclude(group = "org.apache.kafka", module = "kafka-clients") }
    testImplementation(platform(libs.spring.boot.bom)) // only for JUnit/AssertJ versions
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testImplementation(libs.jqwik)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile> {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror")) // no new warnings (root definition of done)
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("-Duser.timezone=UTC")
    systemProperty("repoRoot", rootDir.absolutePath) // real reference data, e.g. calendars
}
