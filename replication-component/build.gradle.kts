import com.google.protobuf.gradle.*
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    kotlin("jvm")
    kotlin("plugin.spring")
    `java-library`
    id("com.google.protobuf") version "0.9.6"
}

group = "org.pirsbd.tsdb"
version = "0.0.1-SNAPSHOT"

kotlin {
    jvmToolchain(21)
}

repositories {
    mavenCentral()
}

dependencies {
    api(platform(SpringBootPlugin.BOM_COORDINATES))
    api(project(":application-component"))
    api("com.google.protobuf:protobuf-java")
    api("io.grpc:grpc-kotlin-stub:1.4.3")
    api("io.grpc:grpc-stub")
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core")
    implementation("io.grpc:grpc-protobuf")
    implementation("org.springframework.boot:spring-boot")
    implementation("org.springframework:spring-context")
    testImplementation(kotlin("test-junit5"))
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:4.32.0"
    }
    plugins {
        id("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:1.75.0"
        }
        id("grpckt") {
            artifact = "io.grpc:protoc-gen-grpc-kotlin:1.4.3:jdk8@jar"
        }
    }
    generateProtoTasks {
        all().forEach { task ->
            task.plugins {
                maybeCreate("grpc")
                maybeCreate("grpckt")
            }
        }
    }
}


tasks.withType<Test> {
    useJUnitPlatform()
}
