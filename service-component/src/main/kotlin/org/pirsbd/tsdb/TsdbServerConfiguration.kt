package org.pirsbd.tsdb

import config.NodeRole
import config.ReplicationConfig
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory
import org.pirsbd.tsdb.wal.mem.DefaultWalFactory
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import replication.coordination.PrimaryPostApplyHook

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(TsdbConfig::class, ReplicationConfig::class)
class TsdbServerConfiguration {
    @Bean
    fun wal(factory: WalFactory): Wal = factory.get()

    @Bean
    fun walFactory(config: ReplicationConfig, hook: PrimaryPostApplyHook?): WalFactory = when (config.role) {
        NodeRole.PRIMARY -> DefaultWalFactory(checkNotNull(hook)::afterApply)
        NodeRole.FOLLOWER -> DefaultWalFactory()
    }
}
