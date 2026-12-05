package db.provider

import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.beans.factory.config.ConfigurableBeanFactory
import org.springframework.context.annotation.Scope
import org.springframework.stereotype.Service
import kotlin.io.path.Path
import kotlin.io.path.createDirectories
import kotlin.io.path.exists
import kotlin.io.path.isDirectory

@Service
@Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
class DefaultDbInstanceProvider(val config: TsdbConfig) : DbInstanceProvider {
    private lateinit var database: TSDB


    override val db: TSDB
        get() = database

    @PostConstruct
    fun initialize() {
        val directory = Path(config.directory)
        if (directory.exists() && !directory.isDirectory()) {
            throw IllegalStateException("The path at ${directory.toAbsolutePath()} is already taken by a file.")
        }

        directory.createDirectories()
        database = DefaultTSDB(directory)
    }

    @PreDestroy
    fun close() {
        if (::database.isInitialized) {
            database.close()
        }
    }
}

