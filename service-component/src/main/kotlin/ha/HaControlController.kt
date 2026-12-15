package org.pirsbd.tsdb.ha

import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException
import replication.coordination.*
import java.security.MessageDigest

@RestController
@RequestMapping("/internal/ha")
@ConditionalOnProperty(name = ["tsdb.ha.enabled"], havingValue = "true")
class HaControlController(private val controls: HaControlService, @Value("\${tsdb.ha.control-token}") secret: String) {
    private val secret = secret.toByteArray().also { require(it.isNotEmpty()) { "HA requires a control token" } }
    private fun authenticate(token: String?) {
        if (token == null || !MessageDigest.isEqual(secret, token.toByteArray())) {
            throw ResponseStatusException(HttpStatus.UNAUTHORIZED)
        }
    }
    @GetMapping("/status")
    fun status(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?) =
        run { authenticate(token); controls.status() }
    @PostMapping("/freeze")
    suspend fun freeze(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: FreezeRequest) =
        run { authenticate(token); controls.freeze(request) }
    @PostMapping("/promote")
    suspend fun promote(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: PromoteRequest) =
        run { authenticate(token); controls.promote(request) }
    @PostMapping("/renew")
    suspend fun renew(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: RenewRequest) =
        run { authenticate(token); controls.renew(request) }
    @PostMapping("/follow")
    suspend fun follow(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: FollowRequest) =
        run { authenticate(token); controls.follow(request) }
    @PostMapping("/fence")
    suspend fun fence(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: FenceRequest) =
        run { authenticate(token); controls.fence(request) }
    @PostMapping("/diverge")
    suspend fun diverge(@RequestHeader("X-TSDB-HA-Token", required = false) token: String?, @RequestBody request: DivergeRequest) =
        run { authenticate(token); controls.diverge(request) }
}

@RestControllerAdvice
class HaErrors {
    @ExceptionHandler(ControlConflict::class)
    @ResponseStatus(HttpStatus.CONFLICT)
    fun conflict(error: ControlConflict) = mapOf("error" to (error.message ?: "Control conflict"))
    @ExceptionHandler(AuthorityRejected::class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    fun fenced(error: AuthorityRejected) = mapOf("error" to (error.message ?: "Fenced"))
}
