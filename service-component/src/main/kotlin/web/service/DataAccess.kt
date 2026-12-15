package org.pirsbd.tsdb.web.service

import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import replication.coordination.FollowerNode
import replication.coordination.PrimaryNode
import replication.coordination.ReplicaAccess
import replication.coordination.ReplicaState
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import coordination.ManagedNodeState
import replication.coordination.NodeMode

interface DataAccess {
    fun requireRead()
    fun requireWrite()
}

@Service
@ConditionalOnProperty(name = ["tsdb.ha.enabled"], havingValue = "false", matchIfMissing = true)
internal class PrimaryDataAccess : DataAccess {
    override fun requireRead() = Unit
    override fun requireWrite() = Unit
}

@FollowerNode
internal class FollowerDataAccess(private val replica: ReplicaAccess) : DataAccess {
    override fun requireRead() {
        if (replica.status().state != ReplicaState.FOLLOWING) {
            throw ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Follower is disconnected")
        }
    }

    override fun requireWrite() {
        requireRead()
        throw ResponseStatusException(HttpStatus.METHOD_NOT_ALLOWED, "Send mutations to the primary")
    }
}

@Service
@ConditionalOnProperty(name = ["tsdb.ha.enabled"], havingValue = "true")
internal class ManagedDataAccess(private val state: ManagedNodeState) : DataAccess {
    override fun requireRead() {
        val status = state.status()
        if (status.mode == NodeMode.PRIMARY) state.check(status.generation)
        else if (!state.followingConnected()) throw ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Managed node is not serving")
    }
    override fun requireWrite() {
        val status = state.status()
        if (status.mode == NodeMode.FOLLOWER && state.followingConnected()) {
            throw ResponseStatusException(HttpStatus.METHOD_NOT_ALLOWED, "Send mutations to the primary")
        }
        state.check(status.generation)
    }
}
