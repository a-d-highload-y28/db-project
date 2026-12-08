package org.pirsbd.tsdb.web.rest.api

import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import replication.coordination.FollowerNode
import replication.coordination.ReplicaAccess
import replication.coordination.ReplicaStatus

@RestController
@FollowerNode
class ReplicationStatusController(private val replica: ReplicaAccess) {
    @GetMapping("/replication/status")
    fun status(): ReplicaStatus = replica.status()
}
