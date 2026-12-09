package io.github.slg1119.rabbitmq.domain

// Port of ui/src/profiles.ts: broker profiles, pure helpers. Saved profiles live in plugin storage under
// PROFILES_KEY, the chosen one under ACTIVE_PROFILE_KEY, each password in secrets under passwordKey(id).
// With none saved, the settings and the `password` secret are the implicit "Default" profile.

import io.github.slg1119.rabbitmq.broker.RABBITMQ
import io.github.slg1119.rabbitmq.broker.SQS
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.core.DEFAULT_CONFIG
import io.github.slg1119.rabbitmq.core.StatusBarState
import io.github.slg1119.rabbitmq.sqs.SqsProfileFields
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.net.URI
import java.text.Normalizer
import kotlin.math.ceil
import kotlin.math.roundToLong

/** `neutral` | `accent` | `success` | `warning` | `danger`. */
typealias ProfileTone = String
val PROFILE_TONES: List<ProfileTone> = listOf("neutral", "accent", "success", "warning", "danger")

/** What saved and detected profiles share. */
interface ProfileFields {
    val id: String
    val name: String
    val url: String
    val username: String
    /** Empty: all virtual hosts. */
    val vhost: String
    val readOnly: Boolean
    val tone: ProfileTone?
}

@Serializable
data class Profile(
    override val id: String,
    override val name: String,
    override val url: String,
    override val username: String,
    override val vhost: String,
    override val readOnly: Boolean,
    override val tone: ProfileTone? = null,
    val amqpPort: Int? = null,
    val kind: String? = null,
    val sqs: SqsProfileFields? = null
) : ProfileFields

fun profileKind(profile: Profile?): String = profile?.kind ?: RABBITMQ

/** A profile found in the focused workspace's .env files: never saved; its password stays in backend memory. */
data class WorkspaceProfile(
    override val id: String,
    override val name: String,
    override val url: String,
    override val username: String,
    override val vhost: String,
    override val readOnly: Boolean,
    val workspaceId: String,
    val workspaceName: String,
    val files: List<String>,
    val source: String,
    override val tone: ProfileTone? = null
) : ProfileFields

const val DEFAULT_PROFILE_ID = "default"
const val DEFAULT_PROFILE_NAME = "Default"
const val PROFILES_KEY = "profiles"
const val ACTIVE_PROFILE_KEY = "activeProfile"
const val PINNED_PROFILE_KEY = "pinnedProfile"
/** Storage keys whose change means the backend must re-resolve the active profile. */
val PROFILE_STORAGE_KEYS: List<String> = listOf(PROFILES_KEY, ACTIVE_PROFILE_KEY, PINNED_PROFILE_KEY)
const val MAX_PROFILES = 50
const val MAX_NAME = 60
/** Transient workspace profile ids start with this; saved ids never do. */
const val WORKSPACE_ID_PREFIX = "ws-"

private val ID_PATTERN = Regex("^[a-z0-9][a-z0-9_-]{0,63}$")
private val PROD_PATTERN = Regex("\\b(prod|production|prd|live)\\b", RegexOption.IGNORE_CASE)

/** Production-looking name or URL: new profiles start read-only. */
fun isProdLike(vararg texts: String?): Boolean = texts.any { !it.isNullOrEmpty() && PROD_PATTERN.containsMatchIn(it) }

/** The secrets key holding a profile's password; the Default profile keeps the original `password`. */
fun passwordKey(id: String): String = if (id == DEFAULT_PROFILE_ID) "password" else "password:$id"

/** SQS access-key credentials are stored as JSON in secrets. */
fun awsSecretKey(id: String): String = "aws:$id"

fun estimateSqsRequestsPerDay(queueCount: Int, pollSeconds: Int): Long =
    ((ceil(queueCount / 1000.0) + queueCount) * 86400 / pollSeconds).roundToLong()

const val SQS_DEFAULT_POLL_SECONDS = 30

/** SQS uses a 30-second interval when the shared setting has its default value. */
fun effectivePollSeconds(kind: String, pollSeconds: Int): Int {
    val seconds = if (kind == SQS && pollSeconds == DEFAULT_CONFIG.pollSeconds) SQS_DEFAULT_POLL_SECONDS else pollSeconds
    return seconds.coerceIn(2, 300)
}

private val URL_USERINFO = Regex("^([a-z][a-z0-9+.-]*://)[^@/?#]*@", RegexOption.IGNORE_CASE)
/** Removes `user:pass@` from a URL for display. */
fun maskUrl(url: String): String = URL_USERINFO.replaceFirst(url, "$1")

private fun port(v: JsonElement?) = (v as? JsonPrimitive)?.takeIf { !it.isString }?.intOrNull?.takeIf { it in 1..65535 }
private fun isTone(v: JsonElement?): Boolean = v is JsonPrimitive && v.isString && v.content in PROFILE_TONES
private fun str(v: JsonElement?): String? = (v as? JsonPrimitive)?.takeIf { it.isString }?.content
/** JS `name.trim()`: Kotlin's trim also drops the whitespace JS does. */
private fun jsTrim(s: String) = s.trim()

/** Validates what storage holds: drops malformed entries and duplicate or reserved ids, keeps order. */
fun parseProfiles(value: JsonElement?): List<Profile> {
    val array = value as? JsonArray ?: return emptyList()
    val out = mutableListOf<Profile>()
    val seen = HashSet<String>()
    for (item in array) {
        val p = item as? JsonObject ?: continue
        val id = str(p["id"])
        if (id == null || !ID_PATTERN.matches(id) || id == DEFAULT_PROFILE_ID || id.startsWith(WORKSPACE_ID_PREFIX) || id in seen) continue
        val name = str(p["name"])
        val url = str(p["url"])
        if (name == null || jsTrim(name).isEmpty() || url == null) continue
        val kind = str(p["kind"])
        if (p.containsKey("kind") && kind != RABBITMQ && kind != SQS) continue
        val sqs = if (kind == SQS) {
            val checked = validateSqsFields(p["sqs"]) as? SqsFieldsValidation.Valid ?: continue
            checked.fields
        } else null
        out.add(Profile(
            id = id,
            name = jsTrim(name).take(MAX_NAME),
            url = sqs?.let(::sqsUrl) ?: url,
            username = if (sqs == null) str(p["username"]).orEmpty() else "",
            vhost = if (sqs == null) str(p["vhost"]).orEmpty() else "",
            readOnly = p["readOnly"] == JsonPrimitive(true),
            tone = if (isTone(p["tone"])) str(p["tone"]) else null,
            amqpPort = if (sqs == null) port(p["amqpPort"]) else null,
            kind = kind,
            sqs = sqs
        ))
        seen.add(id)
        if (out.size >= MAX_PROFILES) break
    }
    return out
}

private val NON_ID_CHARS = Regex("[^a-z0-9]+")
private val EDGE_DASHES = Regex("^-+|-+$")
private val TRAILING_DASHES = Regex("-+$")

/** A new id from the name, unique among `taken`: `local-copy`, `local-copy-2`, … */
fun newProfileId(name: String, taken: Collection<String>): String {
    var base = Normalizer.normalize(name.lowercase(), Normalizer.Form.NFKD).replace(NON_ID_CHARS, "-").replace(EDGE_DASHES, "").take(40)
    if (base.isEmpty() || base == DEFAULT_PROFILE_ID || base.startsWith(WORKSPACE_ID_PREFIX)) base = "profile-${base.ifEmpty { "1" }}".replace(TRAILING_DASHES, "")
    var id = base
    var n = 2
    while (id in taken) id = "$base-${n++}"
    return id
}

/** The transient profile's id, from the broker it points at, so its history and watchlist follow the broker. */
fun workspaceProfileId(url: String, vhost: String): String {
    val slug = "${hostOf(url)}-$vhost".lowercase().replace(NON_ID_CHARS, "-").replace(EDGE_DASHES, "")
    return "$WORKSPACE_ID_PREFIX${slug.ifEmpty { "broker" }}".take(64)
}

sealed interface ProfileValidation {
    data class Valid(val profile: Profile) : ProfileValidation
    data class Invalid(val error: String) : ProfileValidation
}

private val HTTP_URL = Regex("^https?://[^\\s/]+", RegexOption.IGNORE_CASE)
private val URL_WITH_USERINFO = Regex("^[a-z]+://[^/]*@", RegexOption.IGNORE_CASE)
private val TRAILING_SLASHES = Regex("/+$")

private val SQS_REGION = Regex("^[a-z]{2}(-[a-z]+)+-[0-9]$")
private val SQS_ACCESS_KEY_ID = Regex("^[A-Z0-9]{16,128}$")
private val JS_WHITESPACE = Regex("[\\s\\p{Zs}\\u2028\\u2029\\uFEFF]")

private sealed interface SqsFieldsValidation {
    data class Valid(val fields: SqsProfileFields) : SqsFieldsValidation
    data class Invalid(val error: String) : SqsFieldsValidation
}

private fun validateSqsFields(value: JsonElement?): SqsFieldsValidation {
    fun invalid(message: String) = SqsFieldsValidation.Invalid(message)
    val fields = value as? JsonObject ?: return invalid("Give the SQS profile settings.")
    val region = str(fields["region"])?.takeIf(SQS_REGION::matches)
        ?: return invalid("Enter an AWS region such as us-east-1.")
    val auth = str(fields["auth"])
    if (auth != "keys" && auth != "profile") return invalid("Choose Access keys or AWS profile.")
    val accessKeyId = if (auth == "keys") {
        str(fields["accessKeyId"])?.takeIf(SQS_ACCESS_KEY_ID::matches)
            ?: return invalid("The access key ID needs 16–128 uppercase letters or digits.")
    } else null
    val awsProfile = if (auth == "profile") {
        str(fields["awsProfile"])?.takeIf { it.isNotEmpty() && !JS_WHITESPACE.containsMatchIn(it) }
            ?: return invalid("Enter an AWS profile name without spaces.")
    } else null
    val endpoint = if (fields.containsKey("endpoint")) {
        val endpointError = "The endpoint needs http:// or https:// and a host."
        val raw = str(fields["endpoint"])?.takeIf { HTTP_URL.containsMatchIn(it) && !JS_WHITESPACE.containsMatchIn(it) }
            ?: return invalid(endpointError)
        val url = runCatching { URI(raw).toURL() }.getOrNull()
        if (url == null || url.host.isEmpty() || url.port !in -1..65535) return invalid(endpointError)
        if (!url.userInfo.isNullOrEmpty() && url.userInfo != ":") return invalid("Enter SQS credentials in the access key fields.")
        raw.replace(TRAILING_SLASHES, "")
    } else null
    val queuePrefix = str(fields["queuePrefix"])
    if (fields.containsKey("queuePrefix") && (queuePrefix == null || queuePrefix.length > 80)) {
        return invalid("The queue name prefix can be up to 80 characters.")
    }
    val cloudwatchRates = (fields["cloudwatchRates"] as? JsonPrimitive)?.takeIf { !it.isString }?.booleanOrNull
    if (fields.containsKey("cloudwatchRates") && cloudwatchRates == null) return invalid("CloudWatch rates must be a boolean.")
    return SqsFieldsValidation.Valid(SqsProfileFields(
        region, auth, accessKeyId, awsProfile, endpoint, queuePrefix?.takeIf { it.isNotEmpty() }, cloudwatchRates ?: false
    ))
}

private fun sqsUrl(sqs: SqsProfileFields): String = sqs.endpoint ?: "https://sqs.${sqs.region}.amazonaws.com"

fun sqsProfileHost(sqs: SqsProfileFields): String =
    sqs.endpoint?.takeIf { it.isNotEmpty() }?.let { hostOf(maskUrl(it)) } ?: "sqs · ${sqs.region}"

/** JS `String(value)` for an id given by the panel. */
private fun jsString(v: JsonElement): String = if (v is JsonPrimitive && v.isString) v.content else v.toString()

/**
 * Checks a profile from the panel (`{ id?, name, url, username, vhost, readOnly, tone }`);
 * answers the profile to store or an error message.
 */
fun validateProfile(input: JsonObject, existing: List<Profile>): ProfileValidation {
    val name = str(input["name"])?.let(::jsTrim) ?: ""
    if (name.isEmpty()) return ProfileValidation.Invalid("Give the profile a name.")
    if (name.length > MAX_NAME) return ProfileValidation.Invalid("The name is over $MAX_NAME characters.")
    val kind = str(input["kind"])
    if (input.containsKey("kind") && kind != RABBITMQ && kind != SQS) return ProfileValidation.Invalid("Choose RabbitMQ or Amazon SQS.")
    val sqs = if (kind == SQS) {
        when (val checked = validateSqsFields(input["sqs"])) {
            is SqsFieldsValidation.Valid -> checked.fields
            is SqsFieldsValidation.Invalid -> return ProfileValidation.Invalid(checked.error)
        }
    } else null
    val url = if (sqs != null) sqsUrl(sqs) else {
        val rabbitUrl = str(input["url"])?.let { jsTrim(it).replace(TRAILING_SLASHES, "") }.orEmpty()
        if (!HTTP_URL.containsMatchIn(rabbitUrl)) return ProfileValidation.Invalid("The URL needs http:// or https:// and a host (the management port, e.g. 15672).")
        if (URL_WITH_USERINFO.containsMatchIn(rabbitUrl)) return ProfileValidation.Invalid("Put the user and password in their own fields, not in the URL.")
        if (input.containsKey("username") && str(input["username"]) == null) return ProfileValidation.Invalid("username must be a string.")
        if (input.containsKey("vhost") && str(input["vhost"]) == null) return ProfileValidation.Invalid("vhost must be a string.")
        rabbitUrl
    }
    val amqpPort = input["amqpPort"]
    if (sqs == null && amqpPort != null && port(amqpPort) == null) return ProfileValidation.Invalid("AMQP port must be a whole number 1–65535.")
    val tone = input["tone"]
    if (tone != null && tone != JsonNull && !isTone(tone)) return ProfileValidation.Invalid("tone must be one of ${PROFILE_TONES.joinToString(", ")}.")
    val idElement = input["id"]
    val id = idElement?.let(::jsString)
    if (idElement != null && existing.none { idElement is JsonPrimitive && idElement.isString && it.id == id }) return ProfileValidation.Invalid("No profile \"$id\".")
    if (existing.any { it.id != id && it.name.lowercase() == name.lowercase() }) return ProfileValidation.Invalid("A profile named \"$name\" exists.")
    if (id == null && existing.size >= MAX_PROFILES) return ProfileValidation.Invalid("At most $MAX_PROFILES profiles.")
    val readOnly = (input["readOnly"] as? JsonPrimitive)?.takeIf { !it.isString }?.booleanOrNull
    return ProfileValidation.Valid(Profile(
        id = id ?: newProfileId(name, existing.map { it.id }),
        name = name,
        url = url,
        username = if (sqs == null) str(input["username"])?.let(::jsTrim).orEmpty() else "",
        vhost = if (sqs == null) str(input["vhost"])?.let(::jsTrim).orEmpty() else "",
        // New production-looking profiles start read-only unless the panel says otherwise.
        readOnly = readOnly ?: (id == null && isProdLike(name, sqs?.awsProfile, if (sqs == null) url else sqs.endpoint)),
        tone = if (isTone(tone)) str(tone) else null,
        amqpPort = if (sqs == null) port(amqpPort) ?: existing.find { it.id == id }?.amqpPort else null,
        kind = kind,
        sqs = sqs
    ))
}

/** Which profile is in use. `kind` is `default`, `saved` or `workspace`. */
sealed interface Resolved {
    val kind: String
    val profile: ProfileFields?
    data object Default : Resolved { override val kind = "default"; override val profile: ProfileFields? = null }
    data class Saved(override val profile: Profile) : Resolved { override val kind = "saved" }
    data class Workspace(override val profile: WorkspaceProfile) : Resolved { override val kind = "workspace" }
}

/**
 * Which profile is in use: a detected workspace profile unless the user pinned one; else the
 * stored active id when it names a saved profile; else Default (the settings).
 */
fun resolveProfile(profiles: List<Profile>, activeId: String?, pinned: Boolean, detected: WorkspaceProfile?): Resolved {
    if (detected != null && !pinned) return Resolved.Workspace(detected)
    val saved = profiles.find { it.id == activeId }
    return if (saved != null) Resolved.Saved(saved) else Resolved.Default
}

fun resolvedId(r: Resolved): String = r.profile?.id ?: DEFAULT_PROFILE_ID

/** Settings-derived config with the profile's url/username/vhost on top. */
fun applyProfile(config: Config, r: Resolved): Config {
    val p = r.profile ?: return config
    return config.copy(url = p.url, username = p.username, vhost = p.vhost, amqpPort = (p as? Profile)?.amqpPort)
}

/** What the snapshot tells the panel about the profile in use (no password). */
fun snapshotProfile(r: Resolved, config: Config, readOnly: Boolean, pinned: Boolean, detected: WorkspaceProfile?): SnapshotProfile = SnapshotProfile(
    id = resolvedId(r),
    name = r.profile?.name ?: DEFAULT_PROFILE_NAME,
    kind = r.kind,
    url = (r.profile as? Profile)?.sqs?.let(::sqsProfileHost) ?: maskUrl(config.url),
    username = config.username,
    vhost = config.vhost,
    readOnly = readOnly,
    pinned = pinned,
    detected = detected?.let { DetectedProfile(it.id, it.name, maskUrl(it.url), it.username, it.vhost, it.workspaceName, it.files, it.source) }
)

/** Prefixes `[name]` to the status bar text and names the profile and URL in the tooltip, unless Default. */
fun withProfileStatus(state: StatusBarState, r: Resolved, url: String): StatusBarState {
    val p = r.profile ?: return state
    val host = (p as? Profile)?.sqs?.let(::sqsProfileHost) ?: maskUrl(url)
    return state.copy(text = "[${p.name}] ${state.text}", tooltip = "Profile ${p.name} · $host\n${state.tooltip}".take(256))
}
