package io.github.slg1119.rabbitmq.aws

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.w3c.dom.Element
import org.xml.sax.InputSource
import org.xml.sax.SAXParseException
import org.xml.sax.helpers.DefaultHandler
import java.io.StringReader
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.CancellationException
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory

sealed interface CredentialSource {
    data class Keys(val accessKeyId: String, val secretAccessKey: String, val sessionToken: String? = null) : CredentialSource {
        override fun toString() = "Keys(accessKeyId=$accessKeyId, secret=***)"
    }

    data class Profile(val profile: String) : CredentialSource
}

enum class CredentialErrorCode { SSO_LOGIN_REQUIRED, MFA_REQUIRED, NOT_SUPPORTED, INVALID_CONFIG, STS_FAILED, PROCESS_FAILED, NOT_FOUND }

class CredentialException(val code: CredentialErrorCode, message: String, val profile: String? = null) : Exception(message)

class CredentialProvider(private val source: CredentialSource, private val env: AwsEnv) {
    private val lock = Mutex()
    private var cached: AwsCredentials? = null

    suspend fun get(): AwsCredentials = when (source) {
        is CredentialSource.Keys -> AwsCredentials(source.accessKeyId, source.secretAccessKey, source.sessionToken)
        is CredentialSource.Profile -> lock.withLock {
            cached?.takeIf { it.expiration == null || it.expiration - env.now() >= REFRESH_WINDOW_MS }?.let { return@withLock it }
            val profile = source.profile
            val config = readIni("AWS_CONFIG_FILE", "config", profile)
            val credentials = readIni("AWS_SHARED_CREDENTIALS_FILE", "credentials", profile)
            resolve(profile, config, credentials, mutableSetOf()).also { cached = it }
        }
    }

    fun region(): String? {
        val profile = (source as? CredentialSource.Profile)?.profile
        val configured = profile?.let { readIni("AWS_CONFIG_FILE", "config", it).profile(it).setting("region") }
        return configured ?: env.env.setting("AWS_REGION") ?: env.env.setting("AWS_DEFAULT_REGION")
    }

    private suspend fun resolve(
        name: String,
        config: Map<String, Map<String, String>>,
        credentials: Map<String, Map<String, String>>,
        visited: MutableSet<String>,
    ): AwsCredentials {
        if (!visited.add(name)) {
            throw CredentialException(CredentialErrorCode.INVALID_CONFIG, "AWS source_profile cycle for profile $name", name)
        }
        val settings = config.profile(name)
        val role = settings.setting("role_arn")
        val session = settings.setting("sso_session")
        val startUrl = settings.setting("sso_start_url")
        val command = settings.setting("credential_process")
        return when {
            role != null -> assumeRole(name, settings, role) { resolve(it, config, credentials, visited) }
            session != null || startUrl != null -> sso(name, settings, session?.let { config["sso-session $it"].orEmpty() } ?: settings)
            command != null -> credentialProcess(name, command)
            else -> credentials[name].orEmpty().staticKeys() ?: settings.staticKeys()
                ?: throw CredentialException(CredentialErrorCode.NOT_FOUND, "AWS credentials not found for profile $name", name)
        }
    }

    private suspend fun assumeRole(
        name: String,
        settings: Map<String, String>,
        role: String,
        resolveSource: suspend (String) -> AwsCredentials,
    ): AwsCredentials {
        val profile = settings.setting("source_profile")
        val credentialSource = settings.setting("credential_source")
        val base = when {
            profile != null -> resolveSource(profile)
            credentialSource == "Environment" -> env.env.staticKeys("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
                ?: throw CredentialException(CredentialErrorCode.NOT_FOUND, "AWS environment credentials not found for profile $name", name)
            credentialSource != null -> throw CredentialException(
                CredentialErrorCode.NOT_SUPPORTED, "Unsupported AWS credential_source for profile $name", name,
            )
            else -> throw CredentialException(CredentialErrorCode.INVALID_CONFIG, "AssumeRole requires a credential source for profile $name", name)
        }
        val region = endpointRegion(settings.setting("region") ?: "us-east-1", name)
        val url = "https://sts.$region.amazonaws.com/"
        val serial = settings.setting("mfa_serial")
        val code = serial?.let {
            val message = "MFA required for AWS profile $name"
            sanitized(CredentialErrorCode.MFA_REQUIRED, message, name) {
                env.askMfa(it, name)?.takeIf(String::isNotBlank)
                    ?: throw CredentialException(CredentialErrorCode.MFA_REQUIRED, message, name)
            }
        }
        val now = env.now()
        val fields = linkedMapOf(
            "Action" to "AssumeRole",
            "Version" to "2011-06-15",
            "RoleArn" to role,
            "RoleSessionName" to (settings.setting("role_session_name") ?: "queue-visualizer-$now"),
        )
        settings.setting("duration_seconds")?.let { fields["DurationSeconds"] = it }
        settings.setting("external_id")?.let { fields["ExternalId"] = it }
        if (serial != null && code != null) {
            fields["SerialNumber"] = serial
            fields["TokenCode"] = code
        }
        val body = fields.entries.joinToString("&") { (key, value) -> "$key=" + awsEncode(value) }
        val statusMessage = "STS AssumeRole failed for profile $name"
        val (status, response) = sanitized(CredentialErrorCode.STS_FAILED, statusMessage, name) {
            val headers = SigV4.sign(SignInput(
                "POST", url, mapOf("content-type" to "application/x-www-form-urlencoded; charset=utf-8"), body,
                region, "sts", base, Instant.ofEpochMilli(now),
            ))
            env.http("POST", url, headers, body)
        }
        if (status !in 200..299) {
            val sensitiveValues = listOfNotNull(base.secretAccessKey, base.sessionToken, code).filter(String::isNotEmpty)
            val errorCode = parseXml(response)?.firstElement("Error")?.text("Code")
                ?.takeIf { candidate -> awsErrorCode.matches(candidate) && sensitiveValues.none { it in candidate } }
            val message = if (errorCode == null) statusMessage else "$statusMessage ($errorCode)"
            throw CredentialException(CredentialErrorCode.STS_FAILED, message, name)
        }
        val result = parseXml(response)?.firstElement("Credentials")
        val key = result?.text("AccessKeyId")
        val secret = result?.text("SecretAccessKey")
        val token = result?.text("SessionToken")
        val expires = parseInstant(result?.text("Expiration"))
        if (key == null || secret == null || token == null || expires == null) {
            throw CredentialException(CredentialErrorCode.STS_FAILED, "Invalid STS response for profile $name", name)
        }
        return AwsCredentials(key, secret, token, expires)
    }

    private suspend fun sso(name: String, settings: Map<String, String>, session: Map<String, String>): AwsCredentials {
        val startUrl = session.setting("sso_start_url")
        val region = session.setting("sso_region")
        val account = settings.setting("sso_account_id")
        val role = settings.setting("sso_role_name")
        if (startUrl == null || region == null || account == null || role == null) {
            throw CredentialException(CredentialErrorCode.INVALID_CONFIG, "Incomplete SSO settings for profile $name", name)
        }
        val portalRegion = endpointRegion(region, name)
        val cacheKey = settings.setting("sso_session") ?: startUrl
        val hash = MessageDigest.getInstance("SHA-1").digest(cacheKey.toByteArray()).toHexString()
        val login = "Run: aws sso login --profile $name"
        val cache = sanitized(CredentialErrorCode.SSO_LOGIN_REQUIRED, login, name) {
            env.readFile(awsPath("sso", "cache", "$hash.json"))?.let(::parseJson)
        }
        val token = cache?.string("accessToken")
        val expires = parseInstant(cache?.string("expiresAt"))
        if (token == null || expires == null || expires <= env.now()) {
            throw CredentialException(CredentialErrorCode.SSO_LOGIN_REQUIRED, login, name)
        }
        val url = "https://portal.sso.$portalRegion.amazonaws.com/federation/credentials" +
            "?account_id=" + awsEncode(account) + "&role_name=" + awsEncode(role)
        val failure = "Could not load SSO credentials for profile $name"
        val (status, body) = sanitized(CredentialErrorCode.INVALID_CONFIG, failure, name) {
            env.http("GET", url, mapOf("x-amz-sso_bearer_token" to token), null)
        }
        if (status == 401 || status == 403) throw CredentialException(CredentialErrorCode.SSO_LOGIN_REQUIRED, login, name)
        return sanitized(CredentialErrorCode.INVALID_CONFIG, failure, name) {
            require(status in 200..299)
            val result = parseJson(body)["roleCredentials"] as JsonObject
            AwsCredentials(
                requireNotNull(result.string("accessKeyId")),
                requireNotNull(result.string("secretAccessKey")),
                requireNotNull(result.string("sessionToken")),
                requireNotNull(result.number("expiration")),
            )
        }
    }

    private suspend fun credentialProcess(name: String, command: String): AwsCredentials =
        sanitized(CredentialErrorCode.PROCESS_FAILED, "credential_process failed for profile $name", name) {
            val output = withContext(Dispatchers.IO) { env.runProcess(command, PROCESS_TIMEOUT_MS) }
            val result = parseJson(output)
            require(result.number("Version") == 1L)
            val expiration = result["Expiration"]?.takeUnless { it === JsonNull }?.let {
                requireNotNull(parseInstant(result.string("Expiration")))
            }
            val token = result["SessionToken"]?.takeUnless { it === JsonNull }?.let {
                requireNotNull(result.string("SessionToken"))
            }
            AwsCredentials(requireNotNull(result.string("AccessKeyId")), requireNotNull(result.string("SecretAccessKey")), token, expiration)
        }

    private fun readIni(variable: String, fileName: String, profile: String): Map<String, Map<String, String>> =
        sanitized(CredentialErrorCode.INVALID_CONFIG, "Could not read AWS $fileName file for profile $profile", profile) {
            val path = env.env.setting(variable) ?: awsPath(fileName)
            env.readFile(path)?.let(AwsIni::parse).orEmpty()
        }

    private fun awsPath(vararg segments: String) = Path.of(env.home, ".aws", *segments).toString()

    private fun endpointRegion(region: String, profile: String): String {
        if (!awsRegion.matches(region)) {
            throw CredentialException(CredentialErrorCode.INVALID_CONFIG, "Invalid AWS region for profile $profile", profile)
        }
        return region
    }

    private companion object {
        const val REFRESH_WINDOW_MS = 300_000L
        const val PROCESS_TIMEOUT_MS = 30_000L
        val awsRegion = Regex("[a-z0-9]+(?:-[a-z0-9]+)+")
        val awsErrorCode = Regex("[A-Za-z][A-Za-z0-9_.-]{0,63}")
    }
}

private fun Map<String, Map<String, String>>.profile(name: String): Map<String, String> =
    this[if (name == "default") "default" else "profile $name"].orEmpty()

private fun Map<String, String>.setting(key: String): String? = this[key]?.takeIf(String::isNotBlank)

private fun Map<String, String>.staticKeys(
    accessKey: String = "aws_access_key_id",
    secretKey: String = "aws_secret_access_key",
    sessionToken: String = "aws_session_token",
): AwsCredentials? {
    val key = setting(accessKey) ?: return null
    val secret = setting(secretKey) ?: return null
    return AwsCredentials(key, secret, setting(sessionToken))
}

private inline fun <T> sanitized(code: CredentialErrorCode, message: String, profile: String, action: () -> T): T =
    try {
        action()
    } catch (error: CancellationException) {
        throw error
    } catch (_: Exception) {
        throw CredentialException(code, message, profile)
    }

private fun parseJson(text: String): JsonObject = Json.parseToJsonElement(text) as JsonObject

private fun JsonObject.string(key: String): String? =
    (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content?.takeIf(String::isNotBlank)

private fun JsonObject.number(key: String): Long? =
    (this[key] as? JsonPrimitive)?.takeUnless { it.isString }?.longOrNull

private fun parseInstant(text: String?): Long? = text?.let {
    try {
        Instant.parse(it).toEpochMilli()
    } catch (_: RuntimeException) {
        null
    }
}

private fun parseXml(text: String): Element? = try {
    val factory = DocumentBuilderFactory.newDefaultInstance().apply {
        isNamespaceAware = true
        setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "")
        setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "")
    }
    val builder = factory.newDocumentBuilder()
    builder.setErrorHandler(object : DefaultHandler() {
        override fun error(e: SAXParseException): Unit = throw e
        override fun fatalError(e: SAXParseException): Unit = throw e
    })
    builder.parse(InputSource(StringReader(text))).documentElement
} catch (_: Exception) {
    null
}

private fun Element.firstElement(name: String): Element? =
    if (localName == name) this else getElementsByTagNameNS("*", name).item(0) as? Element

private fun Element.text(name: String): String? = firstElement(name)?.textContent?.trim()?.takeIf(String::isNotEmpty)
