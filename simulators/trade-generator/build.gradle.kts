// Trade generator (blueprint §3.2: Java 21). Session 3A builds the pure core; the Kafka emitter
// and Spring Boot runner come in 3B.
plugins {
    java
    application
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

application {
    mainClass.set("io.tessera.tradegen.GenerateMain")
}

tasks.named<JavaExec>("run") {
    workingDir = rootDir // data/ and config paths are relative to the repository root
    jvmArgs("-Duser.timezone=UTC")
}

dependencies {
    implementation(platform(libs.spring.boot.bom)) // Jackson version
    implementation("tools.jackson.dataformat:jackson-dataformat-yaml")
    testImplementation(platform(libs.spring.boot.bom)) // only for JUnit/AssertJ versions
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testImplementation(libs.jqwik)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile> {
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror")) // no new warnings (root definition of done)
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("-Duser.timezone=UTC")
}
