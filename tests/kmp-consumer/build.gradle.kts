plugins {
    kotlin("multiplatform") version "2.4.21"
    id("com.squareup.wire") version "7.2.2"
    id("co.touchlab.skie") version "0.10.16"
}

val publishedVersion = providers.gradleProperty("wsProtoVersion").orNull
val generatedClients = layout.buildDirectory.dir("generated/ws")
val generateWsClient = tasks.register<Exec>("generateWsClient") {
    workingDir = file("../..")
    commandLine(
        "go", "run", "./mobilegen/testdata/generate.go", "-language", "kotlin",
        "-out", generatedClients.get().asFile.absolutePath,
    )
    inputs.dir("../../mobilegen")
    inputs.dir("../../example/proto")
    inputs.files("../../go.mod", "../../go.sum")
    outputs.dir(generatedClients)
}

kotlin {
    jvm {
        compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) }
    }
    listOf(iosArm64(), iosSimulatorArm64(), iosX64()).forEach { target ->
        target.binaries.framework {
            baseName = "KmpFixture"
            isStatic = true
        }
    }
    sourceSets {
        commonMain {
            kotlin.srcDir(generateWsClient.map { it.outputs.files.singleFile })
            dependencies {
                implementation("io.gopherex:ws-proto-kotlin:${publishedVersion ?: "1.0"}")
                implementation("com.squareup.wire:wire-runtime:7.2.2")
                implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
            }
        }
    }
}

wire {
    sourcePath { srcDir("../../example/proto") }
    kotlin { rpcRole = "none" }
}

skie {
    analytics { enabled.set(false) }
}
