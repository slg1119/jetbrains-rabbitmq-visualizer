package io.github.slg1119.rabbitmq.bridge
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import io.github.slg1119.rabbitmq.service.*
import kotlinx.coroutines.test.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
class BridgeRouterTest{
    private val host=TestHost()
    private fun router(scope:kotlinx.coroutines.CoroutineScope)=BridgeRouter(RabbitService(host,FakeTransport(emptyMap()),scope))
    private fun params(vararg pairs:Pair<String,String>)=buildJsonObject{pairs.forEach{(k,v)->put(k,v)}}
    @Test fun `storage methods`()=runTest{
        val r=router(backgroundScope);r.dispatch("storage.set",params("key" to "x","value" to "y"))
        assertEquals(JsonPrimitive("y"),r.dispatch("storage.get",params("key" to "x"))["value"])
        assertEquals(JsonArray(listOf(JsonPrimitive("x"))),r.dispatch("storage.keys",params())["value"])
        r.dispatch("storage.delete",params("key" to "x"));assertNull(host.storage.get("x"))
    }
    @Test fun `settings methods`()=runTest{
        val r=router(backgroundScope);r.dispatch("settings.set",params("key" to "vhost","value" to "/"))
        assertEquals(JsonPrimitive("/"),r.dispatch("settings.get",params("key" to "vhost"))["value"])
        assertEquals(JsonPrimitive("/"),r.dispatch("settings.get",params())["value"]!!.jsonObject["vhost"])
    }
    @Test fun `secrets write only even when stored`()=runTest{
        val r=router(backgroundScope);r.dispatch("secrets.set",params("key" to "password:test","value" to "fictional"))
        assertEquals(JsonNull,r.dispatch("secrets.get",params("key" to "password:test"))["value"]);assertEquals(0,host.secretReads)
        assertEquals("fictional",host.secrets.get("password:test"))
        r.dispatch("secrets.delete",params("key" to "password:test"));assertNull(host.secrets.get("password:test"))
    }
    @Test fun `file save`()=runTest{
        val r=router(backgroundScope);r.dispatch("files.saveAs",params("suggestedName" to "test.txt","mimeType" to "text/plain","data" to "hello"))
        assertArrayEquals("hello".toByteArray(),host.files.single().third)
    }
    @Test fun `external URLs restricted`()=runTest{
        val r=router(backgroundScope);r.dispatch("shell.openExternal",params("url" to "https://example.com"));r.dispatch("shell.openExternal",params("url" to "file:///tmp/test"))
        assertEquals(listOf("https://example.com"),host.opened)
    }
    @Test fun `environment`()=runTest{assertEquals(JsonPrimitive("light"),router(backgroundScope).dispatch("env.get",params())["value"]!!.jsonObject["colorScheme"])}
    @Test fun `IDE capabilities and literal usage request`()=runTest{
        val names=mutableListOf<String>()
        var ready=false
        val r=BridgeRouter(RabbitService(host,FakeTransport(emptyMap()),backgroundScope), findUsages={names.add(it)}, ready={ready=true})
        assertEquals(Json.parseToJsonElement("""{"capabilities":["navigate","findUsages"]}"""),r.dispatch("ide.capabilities",params())["value"])
        assertEquals(buildJsonObject {},r.dispatch("ide.findUsages",params("name" to "orders.created"))["value"])
        assertEquals(listOf("orders.created"),names)
        assertEquals(JsonPrimitive(false),r.dispatch("ide.findUsages",params())["ok"])
        assertEquals(buildJsonObject {},r.dispatch("ide.ready",params())["value"])
        assertTrue(ready)
        assertEquals(Json.parseToJsonElement("""{"capabilities":["navigate","findUsages"]}"""),
            r.dispatch("plugin.request",params("name" to "ide.capabilities"))["value"])
    }
    @Test fun `message IDE requests validate and dispatch`()=runTest {
        val opens = mutableListOf<OpenMessage>()
        val diffs = mutableListOf<DiffMessages>()
        val r = BridgeRouter(RabbitService(host,FakeTransport(emptyMap()),backgroundScope),
            findUsages = {}, openMessage = { opens.add(it) }, diffMessages = { diffs.add(it) }, saveRmq = { "rabbitmq/messages/sample.rmq" })
        val absent = router(backgroundScope)
        assertEquals(JsonArray(emptyList()), absent.dispatch("ide.capabilities", params())["value"]!!.jsonObject["capabilities"])
        assertEquals(JsonArray(IDE_CAPABILITIES.map(::JsonPrimitive)), r.dispatch("ide.capabilities", params())["value"]!!.jsonObject["capabilities"])
        val message = MessageText("sample", "")
        val input = params("title" to message.title, "content" to message.content, "language" to "json")
        val diff = buildJsonObject { put("left", input); put("right", input); put("language", "text") }
        suspend fun call(method: String, value: JsonObject, wrapped: Boolean) =
            if (wrapped) r.dispatch("plugin.request", buildJsonObject { put("name", method); put("input", value) })
            else r.dispatch(method, value)
        for (wrapped in listOf(false, true)) {
            assertEquals(JsonObject(emptyMap()), call("ide.openMessage", input, wrapped)["value"])
            assertEquals(JsonObject(emptyMap()), call("ide.diffMessages", diff, wrapped)["value"])
            for ((field, invalid) in listOf(
                "title" to JsonPrimitive(""), "title" to JsonPrimitive("a".repeat(201)), "title" to JsonPrimitive(1),
                "content" to JsonPrimitive(1), "content" to JsonPrimitive("a".repeat(1024 * 1024 + 1)),
                "language" to JsonPrimitive("xml"), "language" to JsonPrimitive(1),
            )) {
                val bad = JsonObject(input + (field to invalid))
                assertEquals(JsonPrimitive("invalid_params"), call("ide.openMessage", bad, wrapped)["error"]!!.jsonObject["code"])
                val badDiff = if (field == "language") JsonObject(diff + (field to invalid)) else JsonObject(diff + ("right" to bad))
                assertEquals(JsonPrimitive("invalid_params"), call("ide.diffMessages", badDiff, wrapped)["error"]!!.jsonObject["code"])
            }
        }
        assertEquals(List(2) { OpenMessage(message, "json") }, opens)
        assertEquals(List(2) { DiffMessages(message, message, "text") }, diffs)
        for (method in listOf("ide.openMessage", "ide.diffMessages"))
            assertEquals(JsonPrimitive("not_found"), absent.dispatch(method, params())["error"]!!.jsonObject["code"])
    }
    @Test fun `unknown method`()=runTest{assertEquals(JsonPrimitive("not_found"),router(backgroundScope).dispatch("missing",params())["error"]!!.jsonObject["code"])}
    @Test fun `handler success and RpcError and other exceptions`()=runTest{
        val service=RabbitService(host,FakeTransport(emptyMap()),backgroundScope)
        service.registry.handle("echo"){it?:JsonNull};service.registry.handle("rpc"){throw failure("invalid_params","bad")};service.registry.handle("other"){error("bad")}
        val r=BridgeRouter(service)
        assertEquals(JsonPrimitive("yes"),r.dispatch("plugin.request",params("name" to "echo","input" to "yes"))["value"])
        assertEquals(JsonPrimitive("invalid_params"),r.dispatch("plugin.request",params("name" to "rpc"))["error"]!!.jsonObject["code"])
        assertEquals(JsonPrimitive("action_failed"),r.dispatch("plugin.request",params("name" to "other"))["error"]!!.jsonObject["code"])
    }
}
