package io.github.slg1119.rabbitmq.aws

import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Locale
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

data class AwsCredentials(
    val accessKeyId: String,
    val secretAccessKey: String,
    val sessionToken: String? = null,
    val expiration: Long? = null,
) {
    override fun toString() = "AwsCredentials(accessKeyId=$accessKeyId, secret=***)"
}

data class SignInput(
    val method: String,
    val url: String,
    val headers: Map<String, String>,
    val body: String,
    val region: String,
    val service: String,
    val credentials: AwsCredentials,
    val now: Instant,
) {
    override fun toString() = "SignInput(method=$method, service=$service)"
}

object SigV4 {
    private const val ALGORITHM = "AWS4-HMAC-SHA256"
    private const val TERMINATOR = "aws4_request"
    private val timestamp = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'", Locale.ROOT).withZone(ZoneOffset.UTC)
    private val whitespace = Regex("\\s+")

    fun sign(input: SignInput): Map<String, String> {
        val url = try {
            URI.create(input.url.replace(" ", "%20"))
        } catch (_: IllegalArgumentException) {
            throw IllegalArgumentException("Invalid SigV4 URL")
        }
        val host = requireNotNull(url.host) { "SigV4 URL requires a host" }
        val headers = sortedMapOf<String, String>()
        input.headers.forEach { (name, value) ->
            val normalizedName = name.lowercase(Locale.ROOT)
            if (normalizedName != "authorization") {
                headers.merge(normalizedName, value) { left, right -> "$left,$right" }
            }
        }
        headers.putIfAbsent("host", if (url.port == -1) host else "$host:" + url.port)
        headers.putIfAbsent("x-amz-date", timestamp.format(input.now))
        input.credentials.sessionToken?.let { headers["x-amz-security-token"] = it }

        val amzDate = normalizeHeader(headers.getValue("x-amz-date"))
        val date = amzDate.take(8)
        val scope = listOf(date, input.region, input.service, TERMINATOR).joinToString("/")
        val signedHeaders = headers.keys.joinToString(";")
        val canonicalHeaders = headers.entries.joinToString("") { (name, value) -> "$name:" + normalizeHeader(value) + "\n" }
        val canonicalPath = url.rawPath.ifEmpty { "/" }.split('/').joinToString("/") { awsEncode(decode(it)) }
        val canonicalRequest = listOf(
            input.method.uppercase(Locale.ROOT),
            canonicalPath,
            canonicalQuery(url.rawQuery),
            canonicalHeaders,
            signedHeaders,
            sha256(input.body),
        ).joinToString("\n")
        val stringToSign = listOf(ALGORITHM, amzDate, scope, sha256(canonicalRequest)).joinToString("\n")
        val key = signingKey(input.credentials.secretAccessKey, date, input.region, input.service)
        val signature = hmac(key, stringToSign).toHexString()
        headers["authorization"] = "$ALGORITHM Credential=" + input.credentials.accessKeyId + "/$scope, " +
            "SignedHeaders=$signedHeaders, Signature=$signature"
        return headers
    }

    fun signingKey(secret: String, yyyymmdd: String, region: String, service: String): ByteArray {
        val dateKey = hmac(("AWS4" + secret).toByteArray(UTF_8), yyyymmdd)
        val regionKey = hmac(dateKey, region)
        val serviceKey = hmac(regionKey, service)
        return hmac(serviceKey, TERMINATOR)
    }

    private fun canonicalQuery(query: String?): String =
        query.orEmpty().split('&').filter(String::isNotEmpty).map { parameter ->
            awsEncode(decode(parameter.substringBefore('='))) to awsEncode(decode(parameter.substringAfter('=', "")))
        }.sortedWith(compareBy({ it.first }, { it.second })).joinToString("&") { (name, value) -> "$name=$value" }

    private fun normalizeHeader(value: String) = value.trim().replace(whitespace, " ")

    private fun decode(value: String) = URLDecoder.decode(value.replace("+", "%2B"), UTF_8)

    private fun sha256(value: String) = MessageDigest.getInstance("SHA-256").digest(value.toByteArray(UTF_8)).toHexString()

    private fun hmac(key: ByteArray, value: String): ByteArray = Mac.getInstance("HmacSHA256").run {
        init(SecretKeySpec(key, algorithm))
        doFinal(value.toByteArray(UTF_8))
    }
}

internal fun awsEncode(value: String): String = URLEncoder.encode(value, UTF_8)
    .replace("+", "%20")
    .replace("*", "%2A")
    .replace("%7E", "~")
