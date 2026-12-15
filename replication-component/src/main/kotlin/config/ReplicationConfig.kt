package config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

enum class NodeRole { PRIMARY, FOLLOWER }

@ConfigurationProperties("tsdb.replication")
data class ReplicationConfig(
    val role: NodeRole = NodeRole.PRIMARY,
    val primaryHost: String = "primary",
    val primaryPort: Int = 9090,
    val keepalive: Keepalive = Keepalive(),
    val startup: StartupRetry = StartupRetry(),
) {
    data class Keepalive(
        val interval: Duration = Duration.ofSeconds(60),
        val timeout: Duration = Duration.ofSeconds(20),
    ) {
        init {
            require(interval > Duration.ZERO) { "keepalive.interval must be positive" }
            require(timeout > Duration.ZERO) { "keepalive.timeout must be positive" }
        }
    }

    data class StartupRetry(
        val initialBackoff: Duration = Duration.ofSeconds(3),
        val maxBackoff: Duration = Duration.ofSeconds(15),
        val maxAttempts: Int = 5,
        val attachTimeout: Duration = Duration.ofSeconds(10),
    ) {
        init {
            require(initialBackoff > Duration.ZERO) { "startup.initial-backoff must be positive" }
            require(maxBackoff >= initialBackoff) { "startup.max-backoff must be at least startup.initial-backoff" }
            require(maxAttempts > 0) { "startup.max-attempts must be positive" }
            require(attachTimeout > Duration.ZERO) { "startup.attach-timeout must be positive" }
        }
    }
}
