package io.github.slg1119.rabbitmq.domain

// Port of ui/src/env-detect.ts: workspace .env auto-detection, a pure parser (no I/O). The profile
// connection source reads the files and turns what this finds into a transient profile.

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets

/** Files read from the workspace root, in priority order: the first one to set a variable wins. */
val ENV_FILES: List<String> = listOf(".env", ".env.local", ".env.development")
/** Larger files are skipped unread. */
const val MAX_ENV_BYTES = 256 * 1024

typealias EnvVars = Map<String, String>

/** A broker found in the variables. `password` stays in the backend; never post or log it. */
data class DetectedBroker(
    /** Management API base URL, without credentials. */
    val url: String,
    val username: String,
    val password: String,
    /** Empty: all virtual hosts. */
    val vhost: String,
    /** The variable the URL came from (e.g. RABBITMQ_URL). */
    val source: String
) {
    override fun toString() = "DetectedBroker(url=$url, username=$username, vhost=$vhost, source=$source)"
}

private val BOM = Regex("^﻿")
private val LINE_BREAK = Regex("\r?\n")
private val ASSIGNMENT = Regex("^\\s*(?:export\\s+)?([A-Za-z_][A-Za-z0-9_.]*)\\s*=\\s*(.*)$")
private val INLINE_COMMENT = Regex("(^|\\s)#.*$")
private val DOUBLE_QUOTE_ESCAPE = Regex("\\\\([nrt\"\\\\$])")

/**
 * Parses dotenv text: `KEY=value` lines, `export` prefix, `#` comments (whole line, or after
 * whitespace in an unquoted value), single quotes (literal) and double quotes (\n \t \" \\ escapes).
 * Later lines in the same file override earlier ones, as dotenv does.
 */
fun parseDotenv(text: String): EnvVars {
    val out = LinkedHashMap<String, String>()
    val lines = text.replaceFirst(BOM, "").split(LINE_BREAK)
    var i = 0
    while (i < lines.size) {
        val m = ASSIGNMENT.find(lines[i])
        if (m == null) { i++; continue }
        val key = m.groupValues[1]
        val rest = m.groupValues[2]
        var value: String
        val quote = rest.firstOrNull()
        if (quote == '"' || quote == '\'' || quote == '`') {
            // A quoted value may span lines until its closing quote.
            var body = rest.substring(1)
            var end = closingQuote(body, quote)
            while (end < 0 && i + 1 < lines.size) {
                body += "\n" + lines[++i]
                end = closingQuote(body, quote)
            }
            value = if (end < 0) body else body.substring(0, end)
            if (quote == '"') value = DOUBLE_QUOTE_ESCAPE.replace(value) { r ->
                when (val c = r.groupValues[1]) { "n" -> "\n"; "r" -> "\r"; "t" -> "\t"; else -> c }
            }
        } else {
            value = INLINE_COMMENT.replaceFirst(rest, "").trim()
        }
        out[key] = value
        i++
    }
    return out
}

private fun closingQuote(body: String, quote: Char): Int {
    var i = 0
    while (i < body.length) {
        if (quote == '"' && body[i] == '\\') { i += 2; continue }
        if (body[i] == quote) return i
        i++
    }
    return -1
}

/** Merges files in priority order: the first file to define a variable wins. */
fun mergeEnv(files: List<EnvVars>): EnvVars {
    val out = LinkedHashMap<String, String>()
    for (vars in files) for ((k, v) in vars) if (k !in out) out[k] = v
    return out
}

/** JS `decodeURIComponent`, answering the input unchanged when it is malformed. */
private fun decode(part: String): String {
    if ('%' !in part) return part
    val bytes = ByteArrayOutputStream()
    var i = 0
    while (i < part.length) {
        val c = part[i]
        if (c == '%') {
            val hex = part.substring(i + 1, minOf(i + 3, part.length))
            val b = if (hex.length == 2 && hex.all { it in '0'..'9' || it in 'a'..'f' || it in 'A'..'F' }) hex.toInt(16) else null
            if (b == null) return part
            bytes.write(b)
            i += 3
        } else {
            val end = if (Character.isHighSurrogate(c) && i + 1 < part.length) i + 2 else i + 1
            bytes.write(part.substring(i, end).toByteArray(StandardCharsets.UTF_8))
            i = end
        }
    }
    return try {
        StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
            .decode(ByteBuffer.wrap(bytes.toByteArray())).toString()
    } catch (_: CharacterCodingException) { part }
}

private data class ParsedUrl(val scheme: String, val host: String, val port: Int?, val username: String, val password: String, val vhost: String?)

private val URL_PARTS = Regex("^([a-z][a-z0-9+.-]*)://(?:([^@/?#]*)@)?(\\[[^\\]]+\\]|[^:/?#]*)(?::(\\d+))?(/[^?#]*)?", RegexOption.IGNORE_CASE)

/** Parses `scheme://user:pass@host:port/vhost` by hand. */
private fun parseUrl(raw: String): ParsedUrl? {
    val m = URL_PARTS.find(raw.trim()) ?: return null
    val scheme = m.groupValues[1]
    val userinfo = m.groups[2]?.value
    val host = m.groupValues[3]
    if (host.isEmpty()) return null
    val port = m.groups[4]?.value
    val path = m.groups[5]?.value
    val colon = userinfo?.indexOf(':') ?: -1
    return ParsedUrl(
        scheme = scheme.lowercase(),
        host = host,
        port = port?.toBigInteger()?.let { if (it > Int.MAX_VALUE.toBigInteger()) Int.MAX_VALUE else it.toInt() },
        username = if (userinfo == null) "" else decode(if (colon < 0) userinfo else userinfo.substring(0, colon)),
        password = if (colon < 0 || userinfo == null) "" else decode(userinfo.substring(colon + 1)),
        // "/" or no path: the broker's default; "/%2F" is the "/" vhost.
        vhost = if (path == null || path == "/") null else decode(path.substring(1))
    )
}

/** AMQP port → management base URL: 5671 or amqps → https on 15671, else http on 15672. */
private fun managementFor(host: String, port: Int?, tls: Boolean): String {
    if (port == 15672 || port == 15671) return "${if (port == 15671 || tls) "https" else "http"}://$host:$port"
    return if (tls || port == 5671) "https://$host:15671" else "http://$host:15672"
}

private val AMQP_VARS = listOf("RABBITMQ_URL", "AMQP_URL", "CLOUDAMQP_URL")
private val HTTP_PREFIX = Regex("^https?://", RegexOption.IGNORE_CASE)
private val AMQP_PREFIX = Regex("^amqps?://", RegexOption.IGNORE_CASE)
private val AMQPS_PREFIX = Regex("^amqps:", RegexOption.IGNORE_CASE)
private val ALL_DIGITS = Regex("^\\d+$")

private fun ParsedUrl.base() = "$scheme://$host${port?.let { ":$it" } ?: ""}"

/**
 * Finds a broker in env variables. RABBITMQ_MANAGEMENT_URL (credentials stripped) wins for the URL;
 * else the first AMQP URL (RABBITMQ_URL, AMQP_URL, CLOUDAMQP_URL) maps to its management port;
 * else RABBITMQ_HOST (+ RABBITMQ_PORT). RABBITMQ_USER/USERNAME, RABBITMQ_PASS/PASSWORD and
 * RABBITMQ_VHOST override the URLs' parts. Null when nothing names a host.
 */
fun detectBroker(vars: EnvVars): DetectedBroker? {
    fun get(k: String) = (vars[k] ?: "").trim()
    var url = ""
    var source = ""
    var username = ""
    var password = ""
    var vhost: String? = null
    fun take(p: ParsedUrl) {
        if (username.isEmpty() && p.username.isNotEmpty()) username = p.username
        if (password.isEmpty() && p.password.isNotEmpty()) password = p.password
        if (vhost == null && p.vhost != null) vhost = p.vhost
    }
    val mgmt = get("RABBITMQ_MANAGEMENT_URL")
    val mgmtParsed = if (mgmt.isNotEmpty()) parseUrl(mgmt) else null
    if (mgmtParsed != null && (mgmtParsed.scheme == "http" || mgmtParsed.scheme == "https")) {
        url = mgmtParsed.base()
        source = "RABBITMQ_MANAGEMENT_URL"
        username = mgmtParsed.username
        password = mgmtParsed.password
    }
    for (key in AMQP_VARS) {
        val p = (if (get(key).isNotEmpty()) parseUrl(get(key)) else null) ?: continue
        if (p.scheme == "http" || p.scheme == "https") {
            // Some projects put the management URL in RABBITMQ_URL.
            if (url.isEmpty()) { url = p.base(); source = key }
            take(p.copy(vhost = null))
        } else if (p.scheme == "amqp" || p.scheme == "amqps") {
            if (url.isEmpty()) { url = managementFor(p.host, p.port, p.scheme == "amqps"); source = key }
            take(p)
        } else continue
        break
    }
    if (url.isEmpty()) {
        val host = get("RABBITMQ_HOST")
        if (host.isEmpty()) return null
        if (HTTP_PREFIX.containsMatchIn(host)) {
            val p = parseUrl(host) ?: return null
            url = p.base()
        } else {
            val port = if (ALL_DIGITS.matches(get("RABBITMQ_PORT"))) get("RABBITMQ_PORT").toBigInteger().let { if (it > Int.MAX_VALUE.toBigInteger()) Int.MAX_VALUE else it.toInt() } else null
            url = managementFor(host.replaceFirst(AMQP_PREFIX, ""), port, AMQPS_PREFIX.containsMatchIn(host))
        }
        source = "RABBITMQ_HOST"
    }
    val user = get("RABBITMQ_USER").ifEmpty { get("RABBITMQ_USERNAME") }
    val pass = vars["RABBITMQ_PASS"] ?: vars["RABBITMQ_PASSWORD"]
    val vh = vars["RABBITMQ_VHOST"]
    return DetectedBroker(
        url = url,
        username = user.ifEmpty { username }.ifEmpty { "guest" },
        password = if (!pass.isNullOrEmpty()) pass else password,
        vhost = if (vh != null) decode(vh.trim()) else vhost ?: "",
        source = source
    )
}

/** A Windows path inside WSL, which the backend does not read as a local path. */
fun isWslPath(path: String): Boolean {
    val p = path.lowercase()
    return p.startsWith("\\\\wsl.localhost\\") || p.startsWith("\\\\wsl$\\") || p.startsWith("//wsl.localhost/") || p.startsWith("//wsl$/")
}

/** Whether a workspace's files are on this machine (hostId local or null, not a WSL UNC path). */
fun isLocalWorkspace(hostId: String?, path: String): Boolean =
    (hostId == "local" || hostId == null) && path.isNotEmpty() && !isWslPath(path)
