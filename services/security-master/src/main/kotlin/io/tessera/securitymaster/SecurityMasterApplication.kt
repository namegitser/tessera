package io.tessera.securitymaster

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/** Security master: system of record for instruments (blueprint §6.1). Skeleton until Phase 01. */
@SpringBootApplication
class SecurityMasterApplication

fun main(args: Array<String>) {
    runApplication<SecurityMasterApplication>(*args)
}
