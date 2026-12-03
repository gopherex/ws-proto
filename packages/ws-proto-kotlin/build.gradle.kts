import org.jetbrains.kotlin.gradle.tasks.KotlinCompilationTask
import org.jetbrains.kotlin.gradle.targets.native.tasks.KotlinNativeSimulatorTest

plugins {
    kotlin("multiplatform") version "2.4.21"
    id("com.squareup.wire") version "7.2.2"
    `maven-publish`
}

group = "io.gopherex"
val workspaceVersion = Regex("\"version\"\\s*:\\s*\"([^\"]+)\"")
    .find(file("../ws-proto-transport/package.json").readText())!!.groupValues[1]
version = providers.gradleProperty("releaseVersion").getOrElse("$workspaceVersion-SNAPSHOT")

kotlin {
    jvm {
        compilerOptions { jvmTarget = org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17 }
        testRuns["test"].executionTask.configure {
            useJUnitPlatform()
            inputs.property("wsProtoTestUrl", providers.environmentVariable("WS_PROTO_TEST_URL").getOrElse(""))
        }
    }
    iosArm64()
    iosSimulatorArm64()
    iosX64()
    sourceSets {
        commonMain.dependencies {
            api("com.squareup.wire:wire-runtime:7.2.2")
            api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
            api("io.ktor:ktor-client-core:3.6.2")
            implementation("io.ktor:ktor-client-websockets:3.6.2")
            implementation("org.jetbrains.kotlinx:atomicfu:0.33.0")
        }
        commonTest {
            kotlin.srcDir(layout.buildDirectory.dir("generated/wire-test"))
            kotlin.srcDir(layout.buildDirectory.dir("generated/ws-test"))
            dependencies {
                implementation(kotlin("test"))
                implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.11.0")
            }
        }
        jvmMain.dependencies { implementation("io.ktor:ktor-client-okhttp:3.6.2") }
        jvmTest.dependencies {
            implementation(kotlin("test-junit5"))
            runtimeOnly("org.junit.jupiter:junit-jupiter-engine:6.1.3")
            runtimeOnly("org.junit.platform:junit-platform-launcher")
        }
        iosMain.dependencies { implementation("io.ktor:ktor-client-darwin:3.6.2") }
    }
}
wire {
    sourcePath { srcDir("../../transport") }
    kotlin { rpcRole = "none" }
}

val wireCompiler = configurations.create("wireCompiler")
val protocBinary = configurations.create("protocBinary")
val protoSchemas = configurations.create("protoSchemas") { isTransitive = false }
val protocOs = if (System.getProperty("os.name").startsWith("Mac")) "osx" else "linux"
val protocArch = if (System.getProperty("os.arch") in listOf("aarch64", "arm64")) "aarch_64" else "x86_64"
val protocPlatform = "$protocOs-$protocArch"
dependencies {
    add(wireCompiler.name, "com.squareup.wire:wire-compiler:7.2.2")
    add(protocBinary.name, "com.google.protobuf:protoc:4.36.2:$protocPlatform@exe")
    add(protoSchemas.name, "com.google.protobuf:protobuf-java:4.36.2")
}
val extractProtoSchemas = tasks.register<Sync>("extractProtoSchemas") {
    from(provider { zipTree(protoSchemas.singleFile) }) { include("google/protobuf/*.proto") }
    into(layout.buildDirectory.dir("proto-includes"))
}
val generateTestMessages = tasks.register<JavaExec>("generateTestMessages") {
    classpath = wireCompiler
    mainClass = "com.squareup.wire.WireCompiler"
    args("--proto_path=${file("../../example/proto")}", "--proto_path=${file("../../mobilegen/testdata/naming")}",
        "--proto_path=${file("../../mobilegen/testdata/wire")}",
        "--kotlin_out=${layout.buildDirectory.dir("generated/wire-test").get().asFile}",
        "--kotlin_rpc_role=none", "echo/v1/echo.proto", "messages.proto", "service.proto", "presence.proto")
    inputs.dir("../../example/proto")
    inputs.dir("../../mobilegen/testdata/naming")
    inputs.dir("../../mobilegen/testdata/wire")
    outputs.dir(layout.buildDirectory.dir("generated/wire-test"))
    doFirst { delete(layout.buildDirectory.dir("generated/wire-test")) }
}
val wsGenerator = layout.buildDirectory.file("bin/protoc-gen-ws-kotlin")
val buildWsGenerator = tasks.register<Exec>("buildWsGenerator") {
    workingDir = file("../..")
    commandLine("go", "build", "-o", wsGenerator.get().asFile.absolutePath, "./cmd/protoc-gen-ws-kotlin")
    inputs.dir("../../mobilegen")
    inputs.dir("../../cmd/protoc-gen-ws-kotlin")
    inputs.files("../../go.mod", "../../go.sum")
    outputs.file(wsGenerator)
}
val generateTestClients = tasks.register<Exec>("generateTestClients") {
    dependsOn(buildWsGenerator, extractProtoSchemas)
    val output = layout.buildDirectory.dir("generated/ws-test")
    inputs.dir("../../example/proto")
    inputs.dir("../../mobilegen/testdata/naming")
    inputs.dir("../../mobilegen/testdata/wire")
    inputs.file(wsGenerator)
    outputs.dir(output)
    doFirst {
        delete(output)
        output.get().asFile.mkdirs()
        val protoc = protocBinary.singleFile
        protoc.setExecutable(true)
        commandLine(protoc.absolutePath,
            "--proto_path=${file("../../example/proto")}", "--proto_path=${file("../../mobilegen/testdata/naming")}",
            "--proto_path=${file("../../mobilegen/testdata/wire")}", "--proto_path=${layout.buildDirectory.dir("proto-includes").get().asFile}",
            "--plugin=protoc-gen-ws-kotlin=${wsGenerator.get().asFile}",
            "--ws-kotlin_out=${output.get().asFile}", "echo/v1/echo.proto", "messages.proto", "service.proto", "well_known.proto", "presence.proto")
    }
}
tasks.withType<KotlinCompilationTask<*>>().configureEach {
    if (name.contains("Test")) dependsOn(generateTestMessages, generateTestClients)
}
tasks.withType<KotlinNativeSimulatorTest>().configureEach {
    providers.environmentVariable("WS_PROTO_IOS_DEVICE").orNull?.let { device.set(it) }
    environment("SIMCTL_CHILD_WS_PROTO_TEST_URL", providers.environmentVariable("WS_PROTO_TEST_URL").getOrElse(""))
    inputs.property("wsProtoTestUrl", providers.environmentVariable("WS_PROTO_TEST_URL").getOrElse(""))
}

publishing {
    publications.withType<MavenPublication>().configureEach {
        pom {
            name = "ws-proto Kotlin Multiplatform"
            description = "Multiplexed protobuf RPC over WebSocket for Kotlin Multiplatform"
            url = "https://github.com/gopherex/ws-proto"
            licenses { license { name = "MIT"; url = "https://opensource.org/licenses/MIT" } }
            scm { url = "https://github.com/gopherex/ws-proto"; connection = "scm:git:https://github.com/gopherex/ws-proto.git" }
        }
    }
    repositories {
        maven {
            name = "GitHubPackages"
            url = uri("https://maven.pkg.github.com/gopherex/ws-proto")
            credentials {
                username = providers.environmentVariable("GITHUB_ACTOR").orNull
                password = providers.environmentVariable("GITHUB_TOKEN").orNull
            }
        }
    }
}
