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
    repositories { mavenCentral() }
}

// Later phases add :simulators:trade-generator and :streaming:flink-positions.
include(":services:security-master")
