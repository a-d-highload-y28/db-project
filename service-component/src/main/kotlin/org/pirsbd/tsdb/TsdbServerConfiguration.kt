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
import replication.coordination.PostApplyHook

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(TsdbConfig::class, ReplicationConfig::class)
class TsdbServerConfiguration {
    @Bean
    fun wal(factory: WalFactory): Wal = factory.get()

    @Bean
    fun walFactory(config: ReplicationConfig, hook: PostApplyHook?): WalFactory = when (config.role) {
        NodeRole.PRIMARY -> DefaultWalFactory(checkNotNull(hook)::afterApply, ::panicOnWalFailure)
        NodeRole.FOLLOWER -> DefaultWalFactory(onFatalFailure = ::panicOnWalFailure)
    }
}

private fun panicOnWalFailure(cause: Throwable) {
    val error = System.err
    error.println("Fatal WAL worker failure")
    cause.printStackTrace(error)
    error.flush()
    // Shutdown hooks would wait for this worker and flush possibly partial writes.
    Runtime.getRuntime().halt(1)
}
