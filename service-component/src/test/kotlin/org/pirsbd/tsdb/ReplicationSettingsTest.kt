package org.pirsbd.tsdb

import config.ReplicationConfig
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.grpc.server.autoconfigure.GrpcServerProperties
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Configuration
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

class ReplicationSettingsTest {
    private val contextRunner = ApplicationContextRunner()
        .withInitializer(ConfigDataApplicationContextInitializer())
        .withUserConfiguration(SettingsConfiguration::class.java)

    @Test
    fun `custom keepalive is shared with the server`() {
        contextRunner.withPropertyValues(
            "TSDB_KEEPALIVE_TIME=75s",
            "TSDB_KEEPALIVE_TIMEOUT=12s",
        ).run { context ->
            val keepalive = context.getBean(ReplicationConfig::class.java).keepalive
            assertEquals(Duration.ofSeconds(75), keepalive.interval)
            assertEquals(Duration.ofSeconds(12), keepalive.timeout)

            val server = context.getBean(GrpcServerProperties::class.java).keepalive
            assertEquals(Duration.ofSeconds(75), server.time)
            assertEquals(Duration.ofSeconds(12), server.timeout)
            assertEquals(Duration.ofSeconds(75), server.permit.time)
            assertFalse(server.permit.isWithoutCalls)
        }
    }

    @Test
    fun `replication settings bind with the documented defaults`() {
        contextRunner.run { context ->
            val settings = context.getBean(ReplicationConfig::class.java)
            assertEquals(Duration.ofSeconds(60), settings.keepalive.interval)
            assertEquals(Duration.ofSeconds(20), settings.keepalive.timeout)
            assertEquals(Duration.ofSeconds(3), settings.startup.initialBackoff)
            assertEquals(Duration.ofSeconds(15), settings.startup.maxBackoff)
            assertEquals(5, settings.startup.maxAttempts)
            assertEquals(Duration.ofSeconds(10), settings.startup.attachTimeout)

            val server = context.getBean(GrpcServerProperties::class.java).keepalive
            assertEquals(Duration.ofSeconds(60), server.time)
            assertEquals(Duration.ofSeconds(20), server.timeout)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = [
        "startup.max-attempts=0",
        "startup.initial-backoff=0s",
        "startup.max-backoff=-1s",
        "startup.max-backoff=2s",
        "startup.attach-timeout=0s",
        "keepalive.interval=0s",
        "keepalive.timeout=-1s",
    ])
    fun `invalid replication settings are rejected`(setting: String) {
        contextRunner.withPropertyValues("tsdb.replication.$setting").run { context ->
            assertThat(context).hasFailed()
            assertThat(context.startupFailure).hasRootCauseInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(ReplicationConfig::class, GrpcServerProperties::class)
    class SettingsConfiguration
}
