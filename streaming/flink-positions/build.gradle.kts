// Live positions (P04; blueprint §3.3). Flink 2.2 DataStream job, built for Java 17: Amazon Managed
// Service for Apache Flink (the P14 target) runs Java 17 and does not support Java 21 (#80).
plugins {
    java
    alias(libs.plugins.shadow)
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(17)) }
}

// The Avro contracts are read from the classpath: the same files the contract tests check.
sourceSets { main { resources.srcDir(rootDir.resolve("contracts/avro")) } }

dependencies {
    // Provided by the Flink cluster at run time: compile against it, never ship it in the jar.
    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.clients)
    compileOnly(libs.flink.table.common) // RowData for the Iceberg sink (in the Flink distribution)
    compileOnly(libs.flink.table.runtime)
    // Shipped in the job jar (connectors and formats are not part of the Flink distribution).
    implementation(libs.flink.connector.kafka)
    implementation(libs.flink.avro)
    implementation(libs.jedis) // Redis sink: no maintained official Flink Redis connector
    implementation(libs.jackson.databind) // P09: predict:batch requests and responses
    implementation(libs.iceberg.flink.runtime) // Iceberg sink: two-phase commit on checkpoint
    implementation(libs.iceberg.aws.bundle) // S3FileIO (SeaweedFS locally, Amazon S3 in AWS)
    // Iceberg's Flink catalog loader still takes a Hadoop Configuration (no HDFS is used).
    implementation(libs.hadoop.client.api)
    implementation(libs.hadoop.client.runtime)
    // Confluent's registry client pulls its kafka-clients fork ("-ccs"), which wins version
    // resolution (7.5.3 > 4.x) and is not on Maven Central: use the connector's Apache client.
    implementation(libs.flink.avro.confluent) { exclude(group = "org.apache.kafka", module = "kafka-clients") }

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.table.common)
    testImplementation(libs.flink.table.runtime)
    testImplementation(libs.flink.test.utils)
    // The operator test harnesses (KeyedOneInputStreamOperatorTestHarness, ...) live in test jars.
    testImplementation(variantOf(libs.flink.streaming.java) { classifier("tests") })
    testImplementation(variantOf(libs.flink.runtime) { classifier("tests") })
    testImplementation(platform(libs.spring.boot.bom)) // only for JUnit/AssertJ versions
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testImplementation(libs.jqwik)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform { includeEngines("junit-jupiter", "jqwik") }
    jvmArgs("-Duser.timezone=UTC", "--add-opens=java.base/java.util=ALL-UNNAMED")
}

tasks.shadowJar {
    archiveClassifier.set("") // build/libs/flink-positions.jar is what `flink run` submits
    isZip64 = true // Iceberg + Hadoop client push the jar past 65,535 entries
    mergeServiceFiles()
    manifest { attributes["Main-Class"] = "io.tessera.positions.PositionsJob" } // what `flink run` starts
}
