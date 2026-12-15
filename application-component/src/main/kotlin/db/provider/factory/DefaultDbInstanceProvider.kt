package db.provider

import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import org.springframework.stereotype.Service
import kotlin.io.path.Path
import kotlin.io.path.createDirectories
import kotlin.io.path.exists
import kotlin.io.path.isDirectory

@Service
class DefaultDbInstanceProvider(
    private val config: TsdbConfig,
    private val factory: DbInstanceFactory,
) : DbInstanceProvider {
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
        database = factory.get(directory)
    }

    @PreDestroy
    fun close() {
        if (::database.isInitialized) {
            database.close()
        }
    }
}

