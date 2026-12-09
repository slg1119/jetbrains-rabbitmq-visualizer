package io.github.slg1119.rabbitmq.service

import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.domain.*
import io.github.slg1119.rabbitmq.handlers.ProfileHandlers
import io.github.slg1119.rabbitmq.handlers.SqsTestResult
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/** Port of ui/src/worker-profiles.test.ts. */
class WorkerProfilesTest {
    private val localCopy = """{"id":"local-copy","name":"Local copy","url":"http://other-host:15672","username":"bob","vhost":"","readOnly":false}"""

    /** An empty healthy broker; records every call's URL and decoded Basic credentials. */
    private fun stubFetch() = StubBroker { r ->
        when {
            "/api/overview" in r.url -> StubBroker.json("""{"cluster_name":"rabbit@test","rabbitmq_version":"4.1.0"}""")
            "/api/queues" in r.url -> StubBroker.json("""[{"name":"jobs","vhost":"/","messages":7,"messages_ready":7}]""")
            "/api/exchanges/" in r.url -> StubBroker.json("""{"routed":true}""")
            else -> StubBroker.json("[]")
        }
    }
    private fun lastStatus(host: WorkspaceHost) = host.inner.statuses.last()

    @Test fun `activate switches the URL and credentials fetch uses, the status bar prefix and the history key`() = runTest {
        val stub = stubFetch()
        val host = WorkspaceHost()
        host.storage.set(PROFILES_KEY, Json.parseToJsonElement("[$localCopy]"))
        host.secrets.set("password", "default-pw"); host.secrets.set("password:local-copy", "bob-pw")
        host.settings.set("username", JsonPrimitive("admin"))
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            assertTrue(stub.calls.all { it.url.startsWith("http://localhost:15672/") && it.auth == "admin:default-pw" }, "${stub.calls}")
            assertEquals("7 msgs", lastStatus(host).text)
            stub.calls.clear()
            val state = worker.request("rmq.profiles.activate", obj("""{"id":"local-copy"}""")).jsonObject
            assertEquals("local-copy", state["activeId"]!!.jsonPrimitive.content)
            assertEquals("Local copy", state["current"]!!.jsonObject["name"]!!.jsonPrimitive.content)
            assertTrue(stub.calls.isNotEmpty())
            assertTrue(stub.calls.all { it.url.startsWith("http://other-host:15672/") && it.auth == "bob:bob-pw" }, "${stub.calls}")
            assertEquals("[Local copy] 7 msgs", lastStatus(host).text)
            assertEquals("success", lastStatus(host).tone)
            assertTrue(lastStatus(host).tooltip.startsWith("Profile Local copy · http://other-host:15672\n"))
            val snap = worker.snapshot("rmq.snapshot")
            assertEquals("local-copy", snap.profile?.id)
            assertEquals("http://other-host:15672", snap.url)
            assertEquals(JsonPrimitive("local-copy"), host.storage.get(ACTIVE_PROFILE_KEY))
            assertNotNull(host.storage.get("history"), "Default history stays under \"history\"")
            assertNotNull(host.storage.get("history:local-copy"), "the profile has its own history key")
            // Back to Default: no prefix.
            worker.request("rmq.profiles.activate", obj("""{"id":"default"}"""))
            assertEquals("7 msgs", lastStatus(host).text)
        } finally { worker.deactivate() }
    }

    private val sqsInput = obj("""{
        "kind":"sqs","name":"Development SQS",
        "sqs":{"region":"us-east-1","auth":"keys","accessKeyId":"AKIDEXAMPLE00000","endpoint":"http://sqs.test"}
    }""")
    private val sqsId = "development-sqs"
    private val sqsKey = "aws:$sqsId"
    private val fictionalKey = "fictional-key-for-tests"
    private val fictionalToken = "fictional-token-for-tests"
    private val credentials = buildJsonObject {
        put("secretAccessKey", fictionalKey)
        put("sessionToken", fictionalToken)
    }
    private val sqsIdInput = buildJsonObject { put("id", sqsId) }

    @Test fun `SQS credentials stay in secrets across save blank edits and deletion`() = runTest {
        val host = WorkspaceHost()
        val worker = Worker(host, stubFetch(), backgroundScope)
        try {
            val saved = worker.request("rmq.profiles.save", JsonObject(sqsInput + credentials))
            val list = worker.request("rmq.profiles.list")
            val view = list.jsonObject.getValue("profiles").jsonArray.single().jsonObject
            assertEquals(JsonPrimitive(true), view["hasAwsSecret"])
            assertEquals(JsonPrimitive(false), view["hasPassword"])
            val visible = listOf(saved, list, host.storage.get(PROFILES_KEY), host.inner.emits, host.inner.logs).toString()
            assertFalse(visible.contains(fictionalKey))
            assertFalse(visible.contains(fictionalToken))
            assertEquals(credentials, obj(requireNotNull(host.secrets.get(sqsKey))))

            val edit = JsonObject(sqsInput + sqsIdInput)
            worker.request("rmq.profiles.save", edit)
            worker.request("rmq.profiles.save", JsonObject(edit + obj("""{"secretAccessKey":"","sessionToken":""}""")))
            assertEquals(credentials, obj(requireNotNull(host.secrets.get(sqsKey))))

            val replacement = JsonPrimitive("fictional-replacement-token")
            worker.request("rmq.profiles.save", JsonObject(edit + ("sessionToken" to replacement)))
            assertEquals(JsonObject(credentials + ("sessionToken" to replacement)), obj(requireNotNull(host.secrets.get(sqsKey))))

            worker.request("rmq.profiles.delete", sqsIdInput)
            assertNull(host.secrets.get(sqsKey))
            assertEquals(JsonArray(emptyList()), host.storage.get(PROFILES_KEY))
        } finally { worker.deactivate() }
    }

    @Test fun `SQS saved and draft profiles answer safely and refuse activation without a tester`() = runTest {
        val host = WorkspaceHost()
        val stub = stubFetch()
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            stub.calls.clear()
            val notWired = obj("""{"ok":false,"error":"SQS connection is not wired yet."}""")
            assertEquals(notWired, worker.request("rmq.testProfile", sqsInput))
            val refusedSave = runCatching {
                worker.request("rmq.profiles.save", JsonObject(sqsInput + credentials + ("activate" to JsonPrimitive(true))))
            }.exceptionOrNull() as RpcError
            assertEquals("not_permitted", refusedSave.code)
            assertEquals("SQS connection is not wired yet.", refusedSave.message)
            assertNull(host.storage.get(PROFILES_KEY))
            assertNull(host.secrets.get(sqsKey))

            worker.request("rmq.profiles.save", sqsInput)
            val refusedActivation = runCatching { worker.request("rmq.profiles.activate", sqsIdInput) }.exceptionOrNull() as RpcError
            assertEquals("not_permitted", refusedActivation.code)
            assertEquals(refusedSave.message, refusedActivation.message)
            assertNull(host.storage.get(ACTIVE_PROFILE_KEY))
            assertEquals(notWired, worker.request("rmq.testProfile", sqsIdInput))
            assertTrue(stub.calls.none { it.url.contains("sqs.test") })
        } finally { worker.deactivate() }
    }

    @Test fun `SQS tester receives saved or draft credentials and redacts leaked values`() = runTest {
        val host = WorkspaceHost()
        val stub = stubFetch()
        val worker = Worker(host, stub, backgroundScope)
        val calls = mutableListOf<Pair<Profile, AwsSecret?>>()
        val previousTester = ProfileHandlers.sqsTester
        ProfileHandlers.sqsTester = { profile, secret ->
            calls.add(profile to secret)
            when (calls.size) {
                3 -> SqsTestResult.Failure("Rejected ${secret?.sessionToken}")
                4 -> error("Rejected ${secret?.secretAccessKey}")
                5 -> SqsTestResult.Failure("Access denied.")
                else -> SqsTestResult.Success(3)
            }
        }
        try {
            worker.request("rmq.profiles.save", JsonObject(sqsInput + credentials))
            val persisted = parseProfiles(host.storage.get(PROFILES_KEY)).single()
            val success = obj("""{"ok":true,"queues":3}""")
            assertEquals(success, worker.request("rmq.testProfile", sqsIdInput))
            assertEquals(persisted to AwsSecret(fictionalKey, fictionalToken), calls[0])
            val draft = JsonObject(sqsInput + sqsIdInput + ("secretAccessKey" to JsonPrimitive("fictional-draft-key")))
            assertEquals(success, worker.request("rmq.testProfile", draft))
            assertEquals(persisted to AwsSecret("fictional-draft-key", fictionalToken), calls[1])
            assertEquals(credentials, obj(requireNotNull(host.secrets.get(sqsKey))))

            val safeFailure = obj("""{"ok":false,"error":"SQS connection test failed."}""")
            assertEquals(safeFailure, worker.request("rmq.testProfile", sqsIdInput))
            assertEquals(safeFailure, worker.request("rmq.testProfile", sqsIdInput))
            assertEquals(obj("""{"ok":false,"error":"Access denied."}"""), worker.request("rmq.testProfile", sqsIdInput))
            val awsProfile = obj("""{"region":"us-east-1","auth":"profile","awsProfile":"sandbox"}""")
            val profileDraft = JsonObject(sqsInput + sqsIdInput + ("sqs" to awsProfile) - "name")
            assertEquals(success, worker.request("rmq.testProfile", profileDraft))
            assertEquals("Amazon SQS", calls.last().first.name)
            assertNull(calls.last().second)
            assertEquals(success, worker.request("rmq.testProfile", sqsInput))
            assertNull(calls.last().second, "A draft without an id must not reuse a saved profile's credentials")
            assertTrue(stub.calls.none { it.url.contains("sqs.test") })
            assertFalse(host.inner.logs.toString().contains(fictionalKey))
            assertFalse(host.inner.logs.toString().contains(fictionalToken))

            val activated = worker.request("rmq.profiles.activate", sqsIdInput).jsonObject
            assertEquals(JsonPrimitive(sqsId), activated["activeId"])
            assertEquals(JsonPrimitive("sqs.test"), activated.getValue("current").jsonObject["url"])
        } finally {
            ProfileHandlers.sqsTester = previousTester
            worker.deactivate()
        }
    }

    @Test fun `watchlist is per profile`() = runTest {
        val stub = stubFetch()
        val host = WorkspaceHost()
        host.storage.set(PROFILES_KEY, Json.parseToJsonElement("[$localCopy]"))
        host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive("local-copy"))
        host.storage.set(WATCHLIST_KEY, Json.parseToJsonElement("""[{"vhost":"/","name":"default-q"}]"""))
        val worker = Worker(host, stub, backgroundScope)
        try {
            assertEquals(JsonArray(emptyList()), worker.request("rmq.watchlist", obj("{}")).jsonObject["entries"])
            worker.request("rmq.watchlist", obj("""{"entries":[{"vhost":"/","name":"jobs"}]}"""))
            assertEquals(Json.parseToJsonElement("""[{"vhost":"/","name":"jobs"}]"""), host.storage.get("watchlist:local-copy"))
            assertEquals(Json.parseToJsonElement("""[{"vhost":"/","name":"default-q"}]"""), host.storage.get("watchlist"))
            val snap = worker.snapshot()
            assertEquals(listOf("jobs"), snap.watched.map { it.name })
        } finally { worker.deactivate() }
    }

    /** rmq.publish belongs to Task 2 (MessageHandlers); its refusal is RabbitService.mutate, exercised directly here. */
    @Test @DisplayName("a read-only profile refuses rmq.publish without calling RabbitMQ") fun `a read-only profile refuses rmq publish without calling RabbitMQ`() = runTest {
        val stub = stubFetch()
        val host = WorkspaceHost()
        host.storage.set(PROFILES_KEY, Json.parseToJsonElement("[${localCopy.replace("\"readOnly\":false", "\"readOnly\":true")}]"))
        host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive("local-copy"))
        val worker = Worker(host, stub, backgroundScope)
        try {
            stub.calls.clear()
            val error = runCatching { worker.service.mutate("Publish") { c -> worker.service.client.publish(c.config, c.password, io.github.slg1119.rabbitmq.client.PublishInput("/", "", "jobs", "x")) } }.exceptionOrNull() as RpcError
            assertEquals("not_permitted", error.code)
            assertFalse(stub.calls.any { it.method == "POST" })
            assertEquals(true, worker.snapshot("rmq.snapshot").profile?.readOnly)
        } finally { worker.deactivate() }
    }

    @Test @DisplayName("profiles.save stores the password in secrets and testProfile reports the cluster") fun `profiles save stores the password in secrets and testProfile reports the cluster`() = runTest {
        val stub = stubFetch()
        val host = WorkspaceHost()
        val worker = Worker(host, stub, backgroundScope)
        try {
            val saved = worker.request("rmq.profiles.save", obj("""{"name":"Prod EU","url":"https://prod-mq:15671/","username":"ro","vhost":"/","readOnly":true,"password":"s3cret"}""")).jsonObject
            assertEquals("prod-eu", saved["id"]!!.jsonPrimitive.content)
            assertEquals("s3cret", host.secrets.get("password:prod-eu"))
            assertEquals(JsonPrimitive(true), saved["profiles"]!!.jsonArray[0].jsonObject["hasPassword"])
            assertFalse(saved.toString().contains("s3cret"))
            val ok = worker.request("rmq.testProfile", obj("""{"id":"prod-eu"}"""))
            assertEquals(obj("""{"ok":true,"url":"https://prod-mq:15671","cluster":"rabbit@test","version":"4.1.0"}"""), ok)
            assertEquals("ro:s3cret", stub.calls.last().auth)
            val form = worker.request("rmq.testProfile", obj("""{"url":"http://form:15672","username":"f","password":"fp"}""")).jsonObject
            assertEquals(JsonPrimitive(true), form["ok"])
            assertTrue(stub.calls.last().url.startsWith("http://form:15672/api/overview"))
            worker.request("rmq.profiles.delete", obj("""{"id":"prod-eu"}"""))
            assertNull(host.secrets.get("password:prod-eu"))
            assertEquals(JsonArray(emptyList()), host.storage.get(PROFILES_KEY))
            assertFalse(host.inner.logs.any { it.contains("s3cret") })
        } finally { worker.deactivate() }
    }

    @Test @DisplayName("workspace.changed with a local .env activates the detected profile until a profile is pinned") fun `workspace changed with a local env activates the detected profile until a profile is pinned`(@TempDir tmp: Path) = runTest {
        val dir = Files.createDirectories(tmp.resolve("api"))
        Files.writeString(dir.resolve(".env"), "# app\nexport RABBITMQ_URL=\"amqp://env%40user:env-pa55@env-host:5672/%2F\"\n")
        Files.writeString(dir.resolve(".env.local"), "RABBITMQ_URL=amqp://ignored:x@ignored/\nRABBITMQ_VHOST=\n")
        val stub = stubFetch()
        val host = WorkspaceHost()
        host.storage.set(PROFILES_KEY, Json.parseToJsonElement("[$localCopy]"))
        host.storage.set(ACTIVE_PROFILE_KEY, JsonPrimitive("local-copy"))
        val worker = Worker(host, stub, backgroundScope)
        try {
            worker.request("rmq.refresh")
            assertEquals("[Local copy] 7 msgs", lastStatus(host).text)
            host.focus(dir); worker.profiles.ready()
            stub.calls.clear()
            val snap = worker.snapshot()
            assertEquals("workspace", snap.profile?.kind)
            assertEquals("Workspace: api", snap.profile?.name)
            assertEquals(listOf(".env", ".env.local"), snap.profile?.detected?.files)
            assertEquals("", snap.profile?.vhost, ".env.local sets RABBITMQ_VHOST to empty: first file wins only for variables .env set")
            assertTrue(stub.calls.all { it.url.startsWith("http://env-host:15672/") && it.auth == "env@user:env-pa55" }, "${stub.calls}")
            assertEquals("[Workspace: api] 7 msgs", lastStatus(host).text)
            // The password never leaves the backend.
            assertFalse(host.inner.emits.toString().contains("env-pa55"))
            assertFalse(worker.request("rmq.profiles.list").toString().contains("env-pa55"))
            assertFalse(host.inner.logs.any { it.contains("env-pa55") })

            // Choosing a saved profile pins it; the detected one stays offered.
            worker.request("rmq.profiles.activate", obj("""{"id":"local-copy"}"""))
            assertEquals(JsonPrimitive(true), host.storage.get(PINNED_PROFILE_KEY))
            assertEquals("[Local copy] 7 msgs", lastStatus(host).text)
            assertEquals("Workspace: api", worker.snapshot("rmq.snapshot").profile?.detected?.name)
            // Choosing the detected one unpins.
            worker.request("rmq.profiles.activate", buildJsonObject { put("id", snap.profile!!.id) })
            assertEquals(JsonPrimitive(false), host.storage.get(PINNED_PROFILE_KEY))
            assertEquals("[Workspace: api] 7 msgs", lastStatus(host).text)

            // Save as profile keeps the in-memory password in secrets.
            val saved = worker.request("rmq.profiles.saveDetected", obj("{}")).jsonObject
            assertEquals("api", saved["id"]!!.jsonPrimitive.content)
            assertEquals("env-pa55", host.secrets.get("password:api"))

            // No focused project (the IDE's analogue of a remote workspace) reads nothing: back to the stored profile.
            host.focus(null); worker.profiles.ready()
            worker.request("rmq.refresh")
            assertEquals("[Local copy] 7 msgs", lastStatus(host).text)
            assertNull(worker.snapshot("rmq.snapshot").profile?.detected)
        } finally { worker.deactivate() }
    }

    @Test @DisplayName("autoDetectEnv off ignores the workspace .env") fun `autoDetectEnv off ignores the workspace env`(@TempDir tmp: Path) = runTest {
        val dir = Files.createDirectories(tmp.resolve("api"))
        Files.writeString(dir.resolve(".env"), "AMQP_URL=amqp://u:p@env-host/\n")
        val stub = stubFetch()
        val host = WorkspaceHost()
        host.settings.set("autoDetectEnv", JsonPrimitive(false))
        val worker = Worker(host, stub, backgroundScope)
        try {
            host.focus(dir); worker.profiles.ready()
            val snap = worker.snapshot()
            assertEquals("default", snap.profile?.kind)
            assertNull(snap.profile?.detected)
        } finally { worker.deactivate() }
    }
}
