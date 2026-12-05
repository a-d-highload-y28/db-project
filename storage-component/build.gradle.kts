plugins {
    kotlin("jvm")
    kotlin("plugin.serialization") version "2.4.10"
    application
}

group = "org.pirsbd.tsdb"
version = "1.0-SNAPSHOT"

val coroutinesVersion = "1.10.2"


repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.7.3")
    testImplementation(kotlin("test"))

    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:${coroutinesVersion}")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor:${coroutinesVersion}")
    implementation(project(":application-component"))
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass.set("org.pirsbd.tsdb.MainKt")
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        showStandardStreams = true
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}