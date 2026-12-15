plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}
rootProject.name = "a_d_highload-y28"

include("service-component", "storage-component", "replication-component", "application-component")
include("ha-daemon")
