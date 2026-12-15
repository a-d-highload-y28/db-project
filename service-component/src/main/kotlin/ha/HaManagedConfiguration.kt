package org.pirsbd.tsdb.ha

import coordination.*
import db.provider.DbInstanceProvider
import kotlinx.coroutines.runBlocking
import org.pirsbd.tsdb.wal.*
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.*
import primary.PrimaryReplicationService

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = ["tsdb.ha.enabled"], havingValue = "true")
class HaManagedConfiguration {
    @Bean fun managedNodeState(wal: Wal): ManagedNodeState {
        val disk = wal as PersistentWal
        require(disk.history() != null || runBlocking { disk.getAt(0) == null }) { "Managed mode requires fresh or managed WAL" }
        return ManagedNodeState(history = disk::history, appliedPosition = disk::appliedPosition, storageId = disk.storageId()).also { state ->
            disk.bindAuthority(state) { state.status().generation }
        }
    }
    @Bean fun managedReplicationLifecycle(wal: Wal, state: ManagedNodeState, provider: DbInstanceProvider) =
        ManagedReplicationLifecycle(wal as ManagedWal, state, provider.db::applyReplica)
    @Bean fun managedGrpcService(lifecycle: ManagedReplicationLifecycle) = PrimaryReplicationService(managed = lifecycle)
    @Bean fun haControlService(wal: Wal, state: ManagedNodeState, lifecycle: ManagedReplicationLifecycle) =
        HaControlService(wal as ManagedWal, state, lifecycle)
}
