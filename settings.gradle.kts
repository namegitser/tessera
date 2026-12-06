rootProject.name = "tessera"

pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

dependencyResolutionManagement {
    // Modules may not declare their own repositories: one place, like the version catalog.
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        mavenCentral()
        // Confluent's Avro serializer is not on Maven Central. The filter limits this repo to
        // io.confluent artifacts, so no other dependency can ever be fetched from it.
        maven("https://packages.confluent.io/maven/") {
            content { includeGroup("io.confluent") }
        }
    }
}

include(":services:security-master")
include(":simulators:trade-generator")
include(":streaming:flink-positions") // P04: live positions (Flink 2.2, Java 17)
include(":contracts") // Avro contract tests (schemas themselves live in contracts/avro)
