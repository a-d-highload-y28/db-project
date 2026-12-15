package replication.coordination

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty

// Historical transport fixtures only. These annotations no longer cause production component
// discovery; runtime selection is exclusively tsdb.ha.enabled (standalone or managed).

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@ConditionalOnProperty(name = ["tsdb.replication.role"], havingValue = "primary", matchIfMissing = true)
annotation class PrimaryNode

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@ConditionalOnProperty(name = ["tsdb.replication.role"], havingValue = "follower")
annotation class FollowerNode
