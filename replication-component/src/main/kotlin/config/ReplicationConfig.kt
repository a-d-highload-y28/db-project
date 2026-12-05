package config

import org.springframework.context.annotation.Configuration

//TODO: externalize
@Configuration
class ReplicationConfig {
    val masterHost: String = "primary"
    val masterPort: Int = 9090
}