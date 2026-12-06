package org.pirsbd.tsdb.application_component

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class ApplicationComponentApplication

fun main(args: Array<String>) {
	runApplication<ApplicationComponentApplication>(*args)
}
