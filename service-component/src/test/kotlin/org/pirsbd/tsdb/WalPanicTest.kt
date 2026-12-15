package org.pirsbd.tsdb

import config.NodeRole
import config.ReplicationConfig
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.web.service.configuration.TsdbConfig
import replication.coordination.PostApplyHook
import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class WalPanicTest {
    @TempDir
    private lateinit var directory: Path

    @ParameterizedTest
    @EnumSource(NodeRole::class)
    fun `unexpected WAL apply failure terminates the node`(role: NodeRole) {
        assertPanic(role, "fail")
    }

    @Test
    fun `closing the WAL cannot mask an in-flight write failure`() {
        assertPanic(NodeRole.PRIMARY, "fail-while-closing")
    }

    @Test
    fun `panic occurs before a write completion handler can wait on the WAL worker`() {
        assertPanic(NodeRole.PRIMARY, "fail-with-completion-handler")
    }

    @Test
    fun `closing a WAL while its hook is suspended does not panic`() {
        val (exitCode, output) = runProbe(NodeRole.PRIMARY, "close")

        assertEquals(0, exitCode, output)
        assertContains(output, "WAL closed normally")
        assertContains(output, "Shutdown hook ran")
    }

    private fun assertPanic(role: NodeRole, action: String) {
        val (exitCode, output) = runProbe(role, action)

        assertEquals(1, exitCode, output)
        assertContains(output, "Fatal WAL worker failure")
        assertContains(output, "IllegalStateException: injected WAL apply failure")
        assertFalse(output.contains("Shutdown hook ran"), output)
    }

    private fun runProbe(role: NodeRole, action: String): Pair<Int, String> {
        val loaderPaths = generateSequence(javaClass.classLoader) { it.parent }
            .filterIsInstance<URLClassLoader>()
            .flatMap { loader -> loader.urLs.asSequence() }
            .map { Path.of(it.toURI()).toString() }
            .toList()
        val classpath = (loaderPaths + System.getProperty("java.class.path")).joinToString(File.pathSeparator)
        val java = Path.of(System.getProperty("java.home"), "bin", "java")
        val output = directory.resolve("wal-${role.name}-$action.log")
        val data = directory.resolve("data-${role.name}-$action")
        val process = ProcessBuilder(
            java.toString(), "-cp", classpath, WalPanicProcess::class.java.name, role.name, action, data.toString(),
        )
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start()
        try {
            assertTrue(process.waitFor(15, TimeUnit.SECONDS), "WAL probe did not exit: ${Files.readString(output)}")
            return process.exitValue() to Files.readString(output)
        } finally {
            if (process.isAlive) process.destroyForcibly().waitFor(5, TimeUnit.SECONDS)
        }
    }
}

object WalPanicProcess {
    @JvmStatic
    fun main(args: Array<String>) {
        Runtime.getRuntime().addShutdownHook(Thread { System.err.println("Shutdown hook ran") })
        val waitingInWalWorker = CompletableDeferred<Unit>()
        val factory = TsdbServerConfiguration().walFactory(
            ReplicationConfig(role = NodeRole.valueOf(args[0])),
            PostApplyHook {
                waitingInWalWorker.complete(Unit)
                awaitCancellation()
            },
            TsdbConfig(args[2]),
        )
        factory.get().use { wal ->
            if (args[1] == "close") {
                wal.submit(FlushEntry(20L)) { _, _ -> }
                runBlocking { withTimeout(5_000) { waitingInWalWorker.await() } }
            } else {
                failWrite(wal, args[1])
            }
        }
        println("WAL closed normally")
    }

    private fun failWrite(wal: Wal, action: String) {
        val applying = CompletableDeferred<Unit>()
        val allowFailure = CountDownLatch(1)
        val write = wal.submit(FlushEntry(20L)) { _, _ ->
            applying.complete(Unit)
            check(allowFailure.await(5, TimeUnit.SECONDS))
            error("injected WAL apply failure")
        }
        runBlocking { withTimeout(5_000) { applying.await() } }
        var closing: Thread? = null
        try {
            when (action) {
                "fail-while-closing" -> {
                    val queued = wal.submit(FlushEntry(21L)) { _, _ -> }
                    closing = Thread.ofVirtual().start { wal.close() }
                    val closeCause = runBlocking {
                        withTimeout(5_000) { runCatching { queued.await() }.exceptionOrNull() }
                    }
                    check(closeCause?.message == "WAL closed")
                }
                "fail-with-completion-handler" -> write.invokeOnCompletion { wal.close() }
            }
        } finally {
            allowFailure.countDown()
        }
        val failure = runBlocking { runCatching { write.await() }.exceptionOrNull() }
        check(failure?.message == "injected WAL apply failure")
        closing?.join()
    }
}
