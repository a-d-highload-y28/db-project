package org.pirsbd.tsdb

import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(TsdbConfig::class)
class TsdbServerConfiguration {
    @Bean
    fun wal(factory: WalFactory): Wal = factory.get()
}
