package org.pirsbd.tsdb

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication(scanBasePackages = ["org.pirsbd.tsdb", "db.provider", "replication.handlers"])
class TsdbServerApplication

fun main(args: Array<String>) {
    runApplication<TsdbServerApplication>(*args)
}
