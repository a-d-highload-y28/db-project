package replication.coordination

fun interface ReplicaAccess {
    fun status(): ReplicaStatus
}

data class ReplicaStatus(val state: ReplicaState, val reason: ReplicaStopReason?, val appliedLsn: Long)

enum class ReplicaState { FOLLOWING, DISCONNECTED }

enum class ReplicaStopReason {
    CONNECTING,
    STARTUP_EXHAUSTED,
    REBUILD_REQUIRED,
    SESSION_REJECTED,
    TRANSPORT_LOST,
    PROTOCOL_ERROR,
    APPLY_FAILED,
    STOPPED,
}
