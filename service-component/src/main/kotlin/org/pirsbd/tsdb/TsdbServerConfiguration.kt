package org.pirsbd.tsdb

import config.NodeRole
import config.ReplicationConfig
import org.pirsbd.tsdb.wal.PersistentWalFactory
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import replication.coordination.PostApplyHook
import java.nio.file.Path

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(TsdbConfig::class, ReplicationConfig::class)
class TsdbServerConfiguration {
    @Bean
    fun wal(factory: WalFactory): Wal = factory.get()

    @Bean
    fun walFactory(config: ReplicationConfig, hook: PostApplyHook?, storage: TsdbConfig): WalFactory {
        val afterApply: suspend (Long) -> Unit = when (config.role) {
            NodeRole.PRIMARY -> checkNotNull(hook)::afterApply
            NodeRole.FOLLOWER -> { _ -> }
        }
        return PersistentWalFactory(Path.of(storage.directory), afterApply, ::panicOnWalFailure)
    }
}

private fun panicOnWalFailure(cause: Throwable) {
    val error = System.err
    error.println("Fatal WAL worker failure")
    cause.printStackTrace(error)
    error.flush()
    // Shutdown hooks would wait for this worker to stop.
    Runtime.getRuntime().halt(1)
}
