package org.pirsbd.tsdb.web.rest.api

import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import replication.coordination.FollowerNode
import replication.coordination.ReplicaAccess
import replication.coordination.ReplicaStatus
import replication.coordination.ReplicaState
import coordination.ManagedNodeState

@RestController
class ReplicationStatusController(private val replica: ReplicaAccess?, private val managed: ManagedNodeState?) {
    @GetMapping("/replication/status")
    fun status(): Any = managed?.status() ?: replica?.status() ?: ReplicaStatus(ReplicaState.DISCONNECTED, null, -1)
}
