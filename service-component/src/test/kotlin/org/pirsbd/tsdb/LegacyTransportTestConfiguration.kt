package org.pirsbd.tsdb

import config.ReplicationConfig
import db.provider.DbInstanceProvider
import follower.*
import follower.client.*
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.web.service.DataAccess
import org.pirsbd.tsdb.web.service.FollowerDataAccess
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.*
import primary.*
import replication.coordination.*
import replication.handlers.primary.*
import replication.handlers.replica.*

/** Explicit test fixture only: retain transport/receipt/keepalive regression coverage, not runtime startup modes. */
@TestConfiguration(proxyBeanMethods = false)
class LegacyTransportTestConfiguration {
    @Bean @PrimaryNode fun primaryClientBus() = PrimaryClientBus()
    @Bean @PrimaryNode fun primaryHandler(wal: Wal): PrimaryHandler = DefaultPrimaryHandler(wal)
    @Bean @PrimaryNode fun primaryReplicationHandler(handler: PrimaryHandler) = PrimaryReplicationHandler(handler)
    @Bean @PrimaryNode fun primaryReplicationService(bus: PrimaryClientBus, handler: PrimaryReplicationHandler) = PrimaryReplicationService(bus, handler)
    @Bean @FollowerNode fun followerReplicationState() = FollowerReplicationState()
    @Bean @FollowerNode fun replicationClientBus() = ReplicationClientBus()
    @Bean @FollowerNode fun defaultReplicaHandler(provider: DbInstanceProvider): ReplicaHandler = DefaultReplicaHandler(provider)
    @Bean @FollowerNode fun replicationClientHandler(state: FollowerReplicationState, sender: ReplicationClientBus, handler: ReplicaHandler): ReplicationClientHandler =
        StreamingReplicationClientHandler(state, sender, handler)
    @Bean @FollowerNode fun replicationClientManager(config: ReplicationConfig, handler: ReplicationClientHandler, bus: ReplicationClientBus, state: FollowerReplicationState, wal: Wal) =
        ReplicationClientManager(config, handler, bus, state, wal)
    @Bean @Primary @FollowerNode fun followerAccess(state: FollowerReplicationState): DataAccess = FollowerDataAccess(state)
}
