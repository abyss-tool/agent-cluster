// 顶层只声明插件版本与	group / version；仓库在 settings.gradle.kts 统一声明。
plugins {
    kotlin("jvm") version "2.0.21" apply false
    kotlin("android") version "2.0.21" apply false
    kotlin("plugin.serialization") version "2.0.21" apply false
    id("com.android.library") version "8.7.3" apply false
}

allprojects {
    group = "dev.kiora"
    version = "0.1.0-SNAPSHOT"
}
