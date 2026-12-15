package org.pirsbd.tsdb.web.service.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "tsdb.config")
data class TsdbConfig(val directory: String)
