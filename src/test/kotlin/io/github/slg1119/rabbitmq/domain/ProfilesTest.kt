package io.github.slg1119.rabbitmq.domain

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.sqs.SqsProfileFields
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** Port of ui/src/profiles.test.ts. */
class ProfilesTest {
    private val staging = Profile("staging", "Staging", "http://staging:15672", "ops", "app", false)
    private val detected = WorkspaceProfile("ws-localhost-15672-", "Workspace: api", "http://localhost:15672", "guest", "", false, "w1", "api", listOf(".env"), "RABBITMQ_URL")
    private fun input(json: String) = Json.parseToJsonElement(json).jsonObject

    @Test fun `production-looking names and URLs`() {
        for (t in listOf("Prod", "EU production", "prd-1", "Live", "https://rabbit.prod.example.com", "http://mq-live:15672")) assertTrue(isProdLike(t), t)
        for (t in listOf("Product team", "Local copy", "http://localhost:15672", "delivery", "prods")) assertFalse(isProdLike(t), t)
        assertTrue(isProdLike("Staging", "https://prod-mq:15671"))
    }

    @Test @DisplayName("resolution: none → Default (settings)") fun `resolution - none → Default (settings)`() {
        val r = resolveProfile(emptyList(), null, false, null)
        assertEquals("default", r.kind)
        assertEquals("default", resolvedId(r))
        assertEquals(DEFAULT_CONFIG, applyProfile(DEFAULT_CONFIG, r))
        // An active id naming no saved profile also falls back to Default.
        assertEquals("default", resolveProfile(listOf(staging), "gone", false, null).kind)
    }

    @Test @DisplayName("resolution: the active saved profile overrides url, username and vhost") fun `resolution - the active saved profile overrides url, username and vhost`() {
        val r = resolveProfile(listOf(staging), "staging", false, null)
        assertEquals("saved", r.kind)
        val config = applyProfile(DEFAULT_CONFIG.copy(warnAt = 5), r)
        assertEquals(listOf("http://staging:15672", "ops", "app", "5"), listOf(config.url, config.username, config.vhost, config.warnAt.toString()))
    }

    @Test @DisplayName("resolution: a detected workspace profile wins unless pinned") fun `resolution - a detected workspace profile wins unless pinned`() {
        assertEquals("workspace", resolveProfile(listOf(staging), "staging", false, detected).kind)
        val pinned = resolveProfile(listOf(staging), "staging", true, detected)
        assertEquals("saved", pinned.kind)
        assertEquals("default", resolveProfile(emptyList(), "default", true, detected).kind)
    }

    @Test @DisplayName("per-profile keys: Default keeps the original ones") fun `per-profile keys - Default keeps the original ones`() {
        assertEquals("password", passwordKey("default"))
        assertEquals("password:staging", passwordKey("staging"))
        assertEquals("history", historyKey("default"))
        assertEquals("history:staging", historyKey("staging"))
        assertEquals("watchlist", watchlistKey("default"))
        assertEquals("watchlist:staging", watchlistKey("staging"))
        assertEquals("ws-localhost-15672", workspaceProfileId("http://LocalHost:15672", "/"))
    }

    @Test @DisplayName("validateProfile: new prod-like profiles start read-only, explicit choice wins") fun `validateProfile - new prod-like profiles start read-only, explicit choice wins`() {
        val made = validateProfile(input("""{"name":"EU Prod","url":"https://mq.example.com:15671/","username":"ro","vhost":""}"""), emptyList())
        assertTrue(made is ProfileValidation.Valid)
        made as ProfileValidation.Valid
        assertEquals(true, made.profile.readOnly)
        assertEquals("eu-prod", made.profile.id)
        assertEquals("https://mq.example.com:15671", made.profile.url)
        val unticked = validateProfile(input("""{"name":"EU Prod","url":"https://mq","username":"","vhost":"","readOnly":false}"""), emptyList())
        assertTrue(unticked is ProfileValidation.Valid && !unticked.profile.readOnly)
        assertTrue(validateProfile(input("""{"name":"","url":"http://x"}"""), emptyList()) is ProfileValidation.Invalid)
        assertTrue(validateProfile(input("""{"name":"X","url":"amqp://x"}"""), emptyList()) is ProfileValidation.Invalid)
        assertTrue(validateProfile(input("""{"name":"X","url":"http://u:p@x"}"""), emptyList()) is ProfileValidation.Invalid)
        assertTrue(validateProfile(input("""{"name":"staging","url":"http://x"}"""), listOf(staging)) is ProfileValidation.Invalid)
        assertTrue(validateProfile(input("""{"id":"nope","name":"Y","url":"http://x"}"""), listOf(staging)) is ProfileValidation.Invalid)
        val edited = validateProfile(input("""{"id":"staging","name":"Staging","url":"http://s2","username":"ops","vhost":""}"""), listOf(staging))
        assertTrue(edited is ProfileValidation.Valid && edited.profile.id == "staging")
    }

    @Test fun `ids and stored values`() {
        assertEquals("local-copy", newProfileId("Local copy", emptyList()))
        assertEquals("local-copy-2", newProfileId("Local copy", listOf("local-copy")))
        assertEquals("profile-default", newProfileId("Default", emptyList()))
        assertEquals("profile-ws-thing", newProfileId("ws-thing", emptyList()))
        assertTrue(newProfileId("운영", emptyList()).startsWith("profile"))
        val stored = Json.parseToJsonElement("""[
            {"id":"staging","name":"Staging","url":"http://staging:15672","username":"ops","vhost":"app","readOnly":false},
            {"id":"staging","name":"Staging","url":"http://staging:15672","username":"ops","vhost":"app","readOnly":false},
            {"id":"default","name":"x","url":"http://x"}, {"id":"ws-a","name":"x","url":"http://x"}, "junk",
            {"id":"ok","name":" Ok ","url":"http://ok","tone":"nope"}
        ]""")
        assertEquals(listOf(staging, Profile("ok", "Ok", "http://ok", "", "", false)), parseProfiles(stored))
    }

    @Test @DisplayName("status bar: [name] prefix and profile tooltip, unchanged for Default") fun `status bar - name prefix and profile tooltip, unchanged for Default`() {
        val base = StatusBarState("20 msgs", "success", "RabbitMQ")
        assertEquals(base, withProfileStatus(base, Resolved.Default, "http://localhost:15672"))
        val s = withProfileStatus(base, Resolved.Saved(staging), "http://staging:15672")
        assertEquals("[Staging] 20 msgs", s.text)
        assertEquals("success", s.tone)
        assertTrue(s.tooltip.startsWith("Profile Staging · http://staging:15672\n"))
        assertEquals("http://h:1/x", maskUrl("http://u:secret@h:1/x"))
    }
    private val sqsInput = input("""{
        "kind":"sqs","name":"Development SQS","username":"ignored","vhost":"ignored",
        "sqs":{"region":"us-east-1","auth":"keys","accessKeyId":"AKIDEXAMPLE00000"}
    }""")

    @Test fun `SQS profiles derive their URL and round trip through storage`() {
        val profile = (validateProfile(sqsInput, emptyList()) as ProfileValidation.Valid).profile
        assertEquals("https://sqs.us-east-1.amazonaws.com", profile.url)
        assertEquals(listOf("", ""), listOf(profile.username, profile.vhost))
        assertEquals(SqsProfileFields("us-east-1", "keys", accessKeyId = "AKIDEXAMPLE00000", cloudwatchRates = false), profile.sqs)
        assertEquals("sqs", profileKind(profile))
        assertEquals("rabbitmq", profileKind(staging))
        assertEquals("rabbitmq", profileKind(null))
        assertEquals("aws:development-sqs", awsSecretKey(profile.id))
        val saved = RmqJson.encodeToJsonElement(Profile.serializer(), profile).jsonObject
        val stale = JsonObject(saved + ("url" to JsonPrimitive("http://old.test")) + ("amqpPort" to JsonPrimitive(5672)))
        assertEquals(listOf(profile), parseProfiles(JsonArray(listOf(stale))))
        assertEquals(emptyList<Profile>(), parseProfiles(JsonArray(listOf(JsonObject(saved - "sqs")))))

        val custom = input("""{
            "kind":"sqs","name":"Custom","amqpPort":"ignored","username":5,"vhost":false,
            "sqs":{"region":"us-east-1","auth":"profile","awsProfile":"sandbox","endpoint":"http://localhost:29324///",
                   "queuePrefix":"${"x".repeat(80)}","cloudwatchRates":true}
        }""")
        val customProfile = (validateProfile(custom, emptyList()) as ProfileValidation.Valid).profile
        assertEquals("http://localhost:29324", customProfile.url)
        assertEquals(SqsProfileFields("us-east-1", "profile", awsProfile = "sandbox", endpoint = customProfile.url,
            queuePrefix = "x".repeat(80), cloudwatchRates = true), customProfile.sqs)
        assertNull(customProfile.amqpPort)
    }

    @Test fun `SQS validation returns the exact error for malformed fields`() {
        fun error(candidate: JsonObject) = (validateProfile(candidate, emptyList()) as ProfileValidation.Invalid).error
        assertEquals("Choose RabbitMQ or Amazon SQS.", error(JsonObject(sqsInput + ("kind" to JsonPrimitive("unknown")))))
        assertEquals("Give the SQS profile settings.", error(JsonObject(sqsInput - "sqs")))
        val fields = sqsInput.getValue("sqs").jsonObject
        val endpointError = "The endpoint needs http:// or https:// and a host."
        val keyError = "The access key ID needs 16–128 uppercase letters or digits."
        val profileError = "Enter an AWS profile name without spaces."
        val cases = listOf(
            """{"region":""}""" to "Enter an AWS region such as us-east-1.",
            """{"region":"US-East-1"}""" to "Enter an AWS region such as us-east-1.",
            """{"region":"us-east-10"}""" to "Enter an AWS region such as us-east-1.",
            """{"region":"useast1"}""" to "Enter an AWS region such as us-east-1.",
            """{"auth":"other"}""" to "Choose Access keys or AWS profile.",
            """{"accessKeyId":null}""" to keyError,
            """{"accessKeyId":"${"a".repeat(16)}"}""" to keyError,
            """{"accessKeyId":"${"A".repeat(15)}"}""" to keyError,
            """{"accessKeyId":"${"A".repeat(129)}"}""" to keyError,
            """{"auth":"profile"}""" to profileError,
            """{"auth":"profile","awsProfile":""}""" to profileError,
            """{"auth":"profile","awsProfile":"two words"}""" to profileError,
            """{"endpoint":"ftp://example.test"}""" to endpointError,
            """{"endpoint":"http://"}""" to endpointError,
            """{"endpoint":"http://example.test:65536"}""" to endpointError,
            """{"endpoint":"https://user:fixture@example.test"}""" to "Enter SQS credentials in the access key fields.",
            """{"queuePrefix":"${"x".repeat(81)}"}""" to "The queue name prefix can be up to 80 characters.",
            """{"queuePrefix":5}""" to "The queue name prefix can be up to 80 characters.",
            """{"cloudwatchRates":"yes"}""" to "CloudWatch rates must be a boolean."
        )
        for ((overrides, expected) in cases) {
            val candidate = JsonObject(sqsInput + ("sqs" to JsonObject(fields + input(overrides))))
            assertEquals(expected, error(candidate), overrides)
        }
    }

    @Test fun `SQS profiles flag production names and show the region or endpoint host`() {
        val fields = sqsInput.getValue("sqs").jsonObject
        val base = StatusBarState("20 msgs", "success", "Queues")
        fun check(candidate: JsonObject, host: String) {
            val profile = (validateProfile(candidate, emptyList()) as ProfileValidation.Valid).profile
            assertTrue(profile.readOnly)
            val resolved = Resolved.Saved(profile)
            assertEquals(host, snapshotProfile(resolved, DEFAULT_CONFIG, true, false, null).url)
            assertTrue(withProfileStatus(base, resolved, profile.url).tooltip.startsWith("Profile ${profile.name} · $host\n"))
        }
        check(JsonObject(sqsInput + ("name" to JsonPrimitive("EU prod"))), "sqs · us-east-1")
        check(JsonObject(sqsInput + ("sqs" to JsonObject(fields + input("""{"auth":"profile","awsProfile":"orders-production"}""")))), "sqs · us-east-1")
        check(JsonObject(sqsInput + ("sqs" to JsonObject(fields + input("""{"endpoint":"http://sqs-live.example.test:29324"}""")))), "sqs-live.example.test:29324")
    }

    @Test fun `SQS request estimate counts queue attributes and ListQueues pages`() {
        assertEquals(290880L, estimateSqsRequestsPerDay(100, 30))
        assertEquals(1003 * 2880L, estimateSqsRequestsPerDay(1001, 30))
        assertEquals(1728L, estimateSqsRequestsPerDay(1, 100))
    }

    @Test fun `effective polling uses the SQS default and clamps the shared interval`() {
        assertEquals(30, SQS_DEFAULT_POLL_SECONDS)
        assertEquals(30, effectivePollSeconds("sqs", DEFAULT_CONFIG.pollSeconds))
        assertEquals(60, effectivePollSeconds("sqs", 60))
        assertEquals(DEFAULT_CONFIG.pollSeconds, effectivePollSeconds("rabbitmq", DEFAULT_CONFIG.pollSeconds))
        assertEquals(300, effectivePollSeconds("sqs", 900))
        assertEquals(2, effectivePollSeconds("rabbitmq", 1))
    }
}
