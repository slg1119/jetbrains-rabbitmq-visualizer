package io.github.slg1119.rabbitmq.aws

import io.github.slg1119.rabbitmq.client.HttpRequestSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.client.JdkHttpTransport
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

interface AwsEnv {
    val home: String
    val env: Map<String, String>
    fun now(): Long
    fun readFile(path: String): String?
    suspend fun http(method: String, url: String, headers: Map<String, String>, body: String?): Pair<Int, String>
    fun runProcess(command: String, timeoutMs: Long): String
    suspend fun askMfa(serial: String, profile: String): String? = null
}

fun systemAwsEnv(
    transport: HttpTransport,
    requestMfa: suspend (serial: String, profile: String) -> String? = { _, _ -> null },
): AwsEnv = object : AwsEnv {
    override val home: String = System.getProperty("user.home")
    override val env: Map<String, String> = System.getenv()

    override fun now(): Long = System.currentTimeMillis()

    override fun readFile(path: String): String? = try {
        Files.readString(Path.of(path))
    } catch (_: NoSuchFileException) {
        null
    }

    override suspend fun http(method: String, url: String, headers: Map<String, String>, body: String?): Pair<Int, String> {
        // The JDK client generates Host from the URL and rejects an explicit Host header.
        val requestHeaders = if (transport is JdkHttpTransport) headers.filterKeys { !it.equals("host", ignoreCase = true) } else headers
        val response = transport.send(HttpRequestSpec(method, url, requestHeaders, body, 30_000))
        return response.status to response.body
    }

    override suspend fun askMfa(serial: String, profile: String): String? = requestMfa(serial, profile)

    override fun runProcess(command: String, timeoutMs: Long): String = runCredentialProcess(command, timeoutMs)
}

private fun runCredentialProcess(command: String, timeoutMs: Long): String {
    val windows = System.getProperty("os.name").startsWith("Windows", ignoreCase = true)
    val args = if (windows) listOf("cmd.exe", "/c", command) else listOf("/bin/sh", "-c", command)
    val started = System.nanoTime()
    val process = try {
        ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD).start()
    } catch (_: Exception) {
        throw IllegalStateException("Could not start credential_process")
    }
    // Drain stdout while the process runs so a full pipe cannot block its exit.
    val stdout = FutureTask { process.inputStream.bufferedReader(Charsets.UTF_8).use { it.readText() } }
    Thread.startVirtualThread(stdout)
    try {
        process.outputStream.close()
        val budget = TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        fun remaining() = (budget - (System.nanoTime() - started)).coerceAtLeast(0)
        if (!process.waitFor(remaining(), TimeUnit.NANOSECONDS)) throw TimeoutException()
        check(process.exitValue() == 0)
        return stdout.get(remaining(), TimeUnit.NANOSECONDS)
    } catch (_: TimeoutException) {
        throw IllegalStateException("credential_process timed out")
    } catch (_: InterruptedException) {
        Thread.currentThread().interrupt()
        throw IllegalStateException("credential_process interrupted")
    } catch (_: Exception) {
        throw IllegalStateException("credential_process failed")
    } finally {
        if (process.isAlive) {
            process.descendants().use { descendants -> descendants.forEach { it.destroyForcibly() } }
            process.destroyForcibly()
        }
        stdout.cancel(true)
    }
}
