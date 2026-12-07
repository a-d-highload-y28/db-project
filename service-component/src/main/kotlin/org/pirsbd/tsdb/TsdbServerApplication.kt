package org.pirsbd.tsdb

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication(
    scanBasePackages = ["org.pirsbd.tsdb", "db.provider", "replication.handlers", "replication.coordination", "primary", "follower"],
)
class TsdbServerApplication

fun main(args: Array<String>) {
    runApplication<TsdbServerApplication>(*args)
}
