package org.pirsbd.tsdb

import db.provider.DbInstanceProvider
import io.grpc.BindableService
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Import
import primary.PrimaryClientBus
import primary.PrimaryReplicationHandler
import primary.PrimaryReplicationService
import replication.handlers.primary.DefaultPrimaryHandler
import replication.handlers.primary.PrimaryHandler
import replication.handlers.replica.DefaultReplicaHandler
import replication.handlers.replica.ReplicaHandler

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(TsdbConfig::class)
@Import(PrimaryClientBus::class, PrimaryReplicationHandler::class)
class TsdbServerConfiguration {
    @Bean
    fun wal(factory: WalFactory): Wal = factory.get()

    @Bean
    fun primaryHandler(wal: Wal): PrimaryHandler = DefaultPrimaryHandler(wal)

    @Bean
    fun replicaHandler(provider: DbInstanceProvider): ReplicaHandler = DefaultReplicaHandler(provider.db)

    @Bean
    fun replicationService(bus: PrimaryClientBus, handler: PrimaryReplicationHandler): BindableService =
        PrimaryReplicationService(bus = bus, handler = handler)
}
