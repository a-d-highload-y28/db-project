package org.pirsbd.tsdb.web.service

import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import replication.coordination.FollowerNode
import replication.coordination.PrimaryNode
import replication.coordination.ReplicaAccess
import replication.coordination.ReplicaState

interface DataAccess {
    fun requireRead()
    fun requireWrite()
}

@Service
@PrimaryNode
internal class PrimaryDataAccess : DataAccess {
    override fun requireRead() = Unit
    override fun requireWrite() = Unit
}

@Service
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
