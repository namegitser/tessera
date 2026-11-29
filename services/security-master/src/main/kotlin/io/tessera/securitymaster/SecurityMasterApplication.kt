package io.tessera.securitymaster

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import java.time.Clock

/** Security master: system of record for instruments (blueprint §6.1). */
@SpringBootApplication
@ConfigurationPropertiesScan
class SecurityMasterApplication {
    /** "Today" comes from an injectable clock (UTC), so tests can fix the date. */
    @Bean
    fun clock(): Clock = Clock.systemUTC()
}

fun main(args: Array<String>) {
    runApplication<SecurityMasterApplication>(*args)
}
