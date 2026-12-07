package config

import org.springframework.boot.context.properties.ConfigurationProperties

enum class NodeRole { PRIMARY, FOLLOWER }

@ConfigurationProperties("tsdb.replication")
data class ReplicationConfig(
    val role: NodeRole = NodeRole.PRIMARY,
    val primaryHost: String = "primary",
    val primaryPort: Int = 9090,
)
