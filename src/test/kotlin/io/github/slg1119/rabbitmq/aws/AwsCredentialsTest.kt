package io.github.slg1119.rabbitmq.aws

import io.github.slg1119.rabbitmq.client.HttpResponseSpec
import io.github.slg1119.rabbitmq.client.HttpTransport
import kotlinx.coroutines.async
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant

class AwsCredentialsTest {
    private val fake = FakeAwsEnv()

    @Test
    fun usesExplicitKeysWithoutReadingFiles() = runTest {
        val source = CredentialSource.Keys(KEY, SECRET, TOKEN)
        assertEquals(AwsCredentials(KEY, SECRET, TOKEN), CredentialProvider(source, fake).get())
        assertTrue(fake.reads.isEmpty())
        assertTrue(listOf(source, AwsCredentials(KEY, SECRET, TOKEN)).none { SECRET in it.toString() || TOKEN in it.toString() })
    }

    @Test
    fun usesSharedCredentialsBeforeConfigAndHonorsOverrides() = runTest {
        fake.env["AWS_SHARED_CREDENTIALS_FILE"] = "/fixtures/credentials"
        fake.env["AWS_CONFIG_FILE"] = "/fixtures/config"
        fake.files["/fixtures/credentials"] = """
            [dev]
            aws_access_key_id = $KEY
            aws_secret_access_key = $SECRET
            aws_session_token = $TOKEN
        """.trimIndent()
        fake.files["/fixtures/config"] = """
            [profile dev]
            aws_access_key_id = $KEY
            aws_secret_access_key = $SECRET
            region = us-east-1
        """.trimIndent()
        val provider = profile()
        assertEquals(AwsCredentials(KEY, SECRET, TOKEN), provider.get())
        assertEquals("us-east-1", provider.region())
        assertEquals(setOf("/fixtures/credentials", "/fixtures/config"), fake.reads.toSet())
    }

    @Test
    fun defaultProfileFallsBackToStaticConfigAndRegionEnvironment() = runTest {
        fake.config("""
            [default]
            aws_access_key_id = $KEY
            aws_secret_access_key = $SECRET
        """)
        val provider = profile("default")
        assertEquals(AwsCredentials(KEY, SECRET), provider.get())
        assertEquals(null, provider.region())
        fake.env["AWS_DEFAULT_REGION"] = "us-east-1"
        assertEquals("us-east-1", provider.region())
        fake.env["AWS_REGION"] = "us-west-2"
        assertEquals("us-west-2", provider.region())
    }

    @Test
    fun assumesRoleWithSourceProfileAndCachesTheXmlResult() = runTest {
        fake.sourceKeys()
        fake.role("source_profile = base\nexternal_id = orders\nrole_session_name = example\nduration_seconds = 900\nregion = us-west-2")
        fake.responses["https://sts.us-west-2.amazonaws.com/"] = 200 to stsXml()
        val provider = profile()
        val first = async { provider.get() }
        val second = async { provider.get() }
        val expected = AwsCredentials(KEY, SECRET, TOKEN, START + 900_000)
        assertEquals(expected, first.await())
        assertEquals(expected, second.await())
        assertEquals(expected, provider.get())
        val request = fake.requests.single()
        assertEquals("POST", request.method)
        assertEquals(
            "Action=AssumeRole&Version=2011-06-15&RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Forders" +
                "&RoleSessionName=example&DurationSeconds=900&ExternalId=orders",
            request.body,
        )
        val signedHeaders = SigV4.sign(SignInput(
            "POST", request.url, mapOf("content-type" to request.headers.getValue("content-type")),
            request.body.orEmpty(), "us-west-2", "sts", AwsCredentials(KEY, SECRET, TOKEN), Instant.ofEpochMilli(START),
        ))
        assertEquals(signedHeaders, request.headers)
    }

    @Test
    fun rejectsSourceProfileCycles() = runTest {
        fake.config("""
            [profile dev]
            role_arn = $ROLE
            source_profile = base
            [profile base]
            role_arn = $ROLE
            source_profile = dev
        """)
        expectError(CredentialErrorCode.INVALID_CONFIG)
        assertTrue(fake.requests.isEmpty())
    }

    @Test
    fun rejectsUnsupportedCredentialSource() = runTest {
        fake.role("credential_source = Ec2InstanceMetadata")
        expectError(CredentialErrorCode.NOT_SUPPORTED)
        assertTrue(fake.requests.isEmpty())
    }

    @Test
    fun usesEnvironmentCredentialsAndRequestsMfaWhenConfigured() = runTest {
        fake.env.putAll(mapOf("AWS_ACCESS_KEY_ID" to KEY, "AWS_SECRET_ACCESS_KEY" to SECRET, "AWS_SESSION_TOKEN" to TOKEN))
        fake.role("credential_source = Environment\nmfa_serial = arn:aws:iam::123456789012:mfa/dev")
        expectError(CredentialErrorCode.MFA_REQUIRED)
        assertTrue(fake.requests.isEmpty())
        fake.mfa = "123456"
        fake.responses["https://sts.us-east-1.amazonaws.com/"] = 200 to stsXml()
        profile().get()
        val request = fake.requests.single()
        assertEquals("arn:aws:iam::123456789012:mfa/dev" to "dev", fake.lastMfa)
        assertTrue("SerialNumber=arn%3Aaws%3Aiam%3A%3A123456789012%3Amfa%2Fdev&TokenCode=123456" in request.body.orEmpty())
        assertTrue("RoleSessionName=queue-visualizer-$START" in request.body.orEmpty())
        assertEquals(TOKEN, request.headers["x-amz-security-token"])
    }

    @Test
    fun reportsStsErrorCodeWithoutExposingServerMessage() = runTest {
        fake.sourceKeys()
        fake.role("source_profile = base")
        fake.responses["https://sts.us-east-1.amazonaws.com/"] =
            403 to "<ErrorResponse><Error><Code>AccessDenied</Code><Message>$SECRET</Message></Error></ErrorResponse>"
        assertTrue("AccessDenied" in expectError(CredentialErrorCode.STS_FAILED).message.orEmpty())
        fake.responses["https://sts.us-east-1.amazonaws.com/"] =
            403 to "<ErrorResponse><Error><Code>Denied.$TOKEN</Code></Error></ErrorResponse>"
        expectError(CredentialErrorCode.STS_FAILED)
    }

    @Test
    fun rejectsMalformedStsXmlWithoutExposingResponse() = runTest {
        fake.sourceKeys()
        fake.role("source_profile = base")
        fake.responses["https://sts.us-east-1.amazonaws.com/"] = 200 to "<Credentials>$SECRET"
        expectError(CredentialErrorCode.STS_FAILED)
    }

    @Test
    fun loadsSsoSessionBySessionNameAndSendsBearerToken() = runTest {
        fake.ssoSession()
        fake.ssoToken(SESSION_CACHE, START + 3_600_000)
        fake.responses[SSO_URL] = 200 to ssoReply()
        assertEquals(AwsCredentials(KEY, SECRET, TOKEN, START + 900_000), profile().get())
        assertTrue(SESSION_CACHE in fake.reads)
        val request = fake.requests.single()
        assertEquals("GET", request.method)
        assertEquals(SSO_URL, request.url)
        assertEquals(TOKEN, request.headers["x-amz-sso_bearer_token"])
        assertEquals(null, request.body)
    }

    @Test
    fun loadsLegacySsoSessionByStartUrl() = runTest {
        fake.config("""
            [profile dev]
            sso_start_url = https://example.awsapps.com/start
            sso_region = us-east-1
            sso_account_id = 123456789012
            sso_role_name = Queue Operator
        """)
        fake.ssoToken(LEGACY_CACHE, START + 3_600_000)
        fake.responses[SSO_URL] = 200 to ssoReply()
        assertEquals(AwsCredentials(KEY, SECRET, TOKEN, START + 900_000), profile().get())
        assertTrue(LEGACY_CACHE in fake.reads)
    }

    @Test
    fun asksForSsoLoginWhenTokenIsMissingExpiredOrRejected() = runTest {
        fake.ssoSession()
        assertEquals("Run: aws sso login --profile dev", expectError(CredentialErrorCode.SSO_LOGIN_REQUIRED).message)
        fake.ssoToken(SESSION_CACHE, START)
        assertEquals("Run: aws sso login --profile dev", expectError(CredentialErrorCode.SSO_LOGIN_REQUIRED).message)
        assertTrue(fake.requests.isEmpty())
        fake.ssoToken(SESSION_CACHE, START + 3_600_000)
        fake.responses[SSO_URL] = 401 to "Rejected $TOKEN"
        assertEquals("Run: aws sso login --profile dev", expectError(CredentialErrorCode.SSO_LOGIN_REQUIRED).message)
    }

    @Test
    fun runsCredentialProcessBeforeStaticFallback() = runTest {
        fake.config("""
            [profile dev]
            credential_process = example-credentials
            aws_access_key_id = $KEY
            aws_secret_access_key = $SECRET
        """)
        fake.stdout = processJson()
        assertEquals(AwsCredentials(KEY, SECRET, TOKEN, START + 900_000), profile().get())
        assertEquals(listOf("example-credentials" to 30_000L), fake.processes)
    }

    @Test
    fun wrapsInvalidOutputAndProcessFailureWithoutSecretsOrCauses() = runTest {
        fake.config("[profile dev]\ncredential_process = example-credentials")
        fake.stdout = "not json $SECRET $TOKEN"
        val invalid = expectError(CredentialErrorCode.PROCESS_FAILED)
        assertTrue(fake.stdout !in invalid.message.orEmpty())
        fake.processFailure = true
        expectError(CredentialErrorCode.PROCESS_FAILED)
    }

    @Test
    fun refreshesWhenLessThanFiveMinutesRemain() = runTest {
        fake.config("[profile dev]\ncredential_process = example-credentials")
        fake.stdout = processJson()
        val provider = profile()
        provider.get()
        fake.time += 600_000
        provider.get()
        assertEquals(1, fake.processes.size)
        fake.stdout = processJson(START + 1_800_000)
        fake.time++
        assertEquals(START + 1_800_000, provider.get().expiration)
        assertEquals(2, fake.processes.size)
    }

    @Test
    fun reportsMissingCredentialsWithoutARequest() = runTest {
        expectError(CredentialErrorCode.NOT_FOUND)
        assertTrue(fake.requests.isEmpty())
    }

    @Test
    fun systemEnvironmentAdaptsExistingHttpTransport() = runTest {
        val transport = HttpTransport { request ->
            assertEquals("POST", request.method)
            assertEquals("https://example.amazonaws.com/", request.url)
            assertEquals("request", request.body)
            assertEquals("example", request.headers["x-example"])
            HttpResponseSpec(201, "response")
        }
        val env = systemAwsEnv(transport)
        assertEquals(201 to "response", env.http(
            "POST", "https://example.amazonaws.com/", mapOf("x-example" to "example"), "request",
        ))
    }

    private fun profile(name: String = "dev") = CredentialProvider(CredentialSource.Profile(name), fake)

    private suspend fun expectError(code: CredentialErrorCode): CredentialException {
        val error = try {
            profile().get()
            throw AssertionError("Expected credential failure $code")
        } catch (error: CredentialException) {
            error
        }
        assertEquals(code, error.code)
        assertTrue(SECRET !in error.message.orEmpty() && TOKEN !in error.message.orEmpty())
        assertEquals(null, error.cause)
        return error
    }

    private fun stsXml() = """
        <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
          <AssumeRoleResult><Credentials>
            <AccessKeyId>$KEY</AccessKeyId>
            <SecretAccessKey>$SECRET</SecretAccessKey>
            <SessionToken>$TOKEN</SessionToken>
            <Expiration>${Instant.ofEpochMilli(START + 900_000)}</Expiration>
          </Credentials></AssumeRoleResult>
        </AssumeRoleResponse>
    """.trimIndent()

    private fun ssoReply() = """
        {"roleCredentials":{"accessKeyId":"$KEY","secretAccessKey":"$SECRET","sessionToken":"$TOKEN","expiration":${START + 900_000}}}
    """.trimIndent()

    private fun processJson(expires: Long = START + 900_000) = """
        {"Version":1,"AccessKeyId":"$KEY","SecretAccessKey":"$SECRET","SessionToken":"$TOKEN","Expiration":"${Instant.ofEpochMilli(expires)}"}
    """.trimIndent()

    private class FakeAwsEnv : AwsEnv {
        override val home = "/fixtures"
        override val env = mutableMapOf<String, String>()
        val files = mutableMapOf<String, String>()
        val reads = mutableListOf<String>()
        val requests = mutableListOf<Request>()
        val responses = mutableMapOf<String, Pair<Int, String>>()
        val processes = mutableListOf<Pair<String, Long>>()
        var time = START
        var mfa: String? = null
        var lastMfa: Pair<String, String>? = null
        var stdout = ""
        var processFailure = false

        override fun now() = time

        override fun readFile(path: String): String? {
            reads += path
            return files[path]
        }

        override suspend fun http(method: String, url: String, headers: Map<String, String>, body: String?): Pair<Int, String> {
            requests += Request(method, url, headers, body)
            return responses.getValue(url)
        }

        override fun runProcess(command: String, timeoutMs: Long): String {
            processes += command to timeoutMs
            check(!processFailure) { SECRET }
            return stdout
        }

        override suspend fun askMfa(serial: String, profile: String): String? {
            lastMfa = serial to profile
            return mfa
        }

        fun config(text: String) {
            files["$home/.aws/config"] = text.trimIndent()
        }

        fun sourceKeys() {
            files["$home/.aws/credentials"] =
                "[base]\naws_access_key_id = $KEY\naws_secret_access_key = $SECRET\naws_session_token = $TOKEN"
        }

        fun role(settings: String) {
            config("[profile dev]\nrole_arn = $ROLE\n$settings")
        }

        fun ssoSession() = config("""
            [profile dev]
            sso_session = corp
            sso_account_id = 123456789012
            sso_role_name = Queue Operator
            [sso-session corp]
            sso_region = us-east-1
            sso_start_url = https://example.awsapps.com/start
        """)

        fun ssoToken(path: String, expires: Long) {
            files[path] = """{"accessToken":"$TOKEN","expiresAt":"${Instant.ofEpochMilli(expires)}"}"""
        }
    }

    private class Request(val method: String, val url: String, val headers: Map<String, String>, val body: String?)

    private companion object {
        val START = Instant.parse("2026-12-09T01:02:03Z").toEpochMilli()
        const val KEY = "AKIDEXAMPLE"
        const val SECRET = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
        const val TOKEN = "FQoGZXIvYXdzEXAMPLETOKEN"
        const val ROLE = "arn:aws:iam::123456789012:role/orders"
        const val SESSION_CACHE = "/fixtures/.aws/sso/cache/ee0bfd2552fbd840c02cc48b6e823320543c450f.json"
        const val LEGACY_CACHE = "/fixtures/.aws/sso/cache/e8be5486177c5b5392bd9aa76563515b29358e6e.json"
        const val SSO_URL = "https://portal.sso.us-east-1.amazonaws.com/federation/credentials?account_id=123456789012&role_name=Queue%20Operator"
    }
}
