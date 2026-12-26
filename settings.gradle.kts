pluginManagement {
    repositories {
        google()
        mavenCentral()
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        google()
        mavenCentral()
    }
}

rootProject.name = "kiora-cluster"

// 纯 JVM 模块默认参与构建；Android 适配器按需开启（需要本机 Android SDK）。
include(":cluster-core", ":cluster-lan", ":cluster-a2a", ":sample")

if (providers.gradleProperty("withNearby").map { it.toBoolean() }.getOrElse(false)) {
    include(":cluster-nearby")
}
