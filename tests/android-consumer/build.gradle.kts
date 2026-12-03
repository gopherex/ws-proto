buildscript {
    repositories { mavenCentral() }
    dependencies {
        classpath("org.jetbrains.kotlin:kotlin-gradle-plugin:2.4.21")
    }
}

plugins {
    id("com.android.application") version "9.5.3"
}

android {
    namespace = "io.gopherex.wsproto.consumer"
    compileSdk { version = release(37) }
    defaultConfig {
        applicationId = "io.gopherex.wsproto.consumer"
        minSdk = 26
        targetSdk = 35
        versionCode = 1
        versionName = "1.0"
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}

dependencies {
    val wsProtoVersion = providers.gradleProperty("wsProtoVersion")
        .orElse(providers.environmentVariable("WS_PROTO_VERSION")).getOrElse("1.0")
    implementation("io.gopherex:ws-proto-kotlin:$wsProtoVersion")
}
