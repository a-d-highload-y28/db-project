import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins { kotlin("jvm"); application }
group = "org.pirsbd.tsdb"
version = "1.0-SNAPSHOT"
repositories { mavenCentral() }
dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    implementation(project(":application-component"))
    implementation("io.etcd:jetcd-core:0.8.5")
    implementation("tools.jackson.module:jackson-module-kotlin")
    implementation(kotlin("reflect"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core")
    testImplementation(kotlin("test-junit5"))
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
kotlin { jvmToolchain(21) }
application { mainClass.set("org.pirsbd.tsdb.ha.HaDaemonKt") }
tasks.test { useJUnitPlatform { excludeTags("etcd-integration") } }
tasks.register<Test>("etcdIntegrationTest") {
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("etcd-integration") }
}
