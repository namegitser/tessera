// Contract tests only: every Avro schema parses and stays compatible with its version on main.
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ktlint)
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom)) // only for JUnit/AssertJ versions
    testImplementation(libs.avro)
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    // Repository root, so the test finds contracts/avro and can ask git for main's versions.
    systemProperty("repoRoot", rootDir.absolutePath)
    // Which git ref to compare against: origin/main in CI, overridable locally.
    val baseRef = System.getenv("CONTRACT_BASE_REF") ?: "origin/main"
    systemProperty("contractBaseRef", baseRef)
    // Tell Gradle what the test reads, so editing a schema re-runs it instead of "up-to-date".
    inputs.dir(rootDir.resolve("contracts/avro")).withPropertyName("avroSchemas")
    inputs.property("contractBaseRef", baseRef)
}
