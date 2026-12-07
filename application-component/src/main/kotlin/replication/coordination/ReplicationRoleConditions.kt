package replication.coordination

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@ConditionalOnProperty(name = ["tsdb.replication.role"], havingValue = "primary", matchIfMissing = true)
annotation class PrimaryNode

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@ConditionalOnProperty(name = ["tsdb.replication.role"], havingValue = "follower")
annotation class FollowerNode
