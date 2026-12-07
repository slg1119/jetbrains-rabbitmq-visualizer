package io.github.slg1119.rabbitmq.service
import io.github.slg1119.rabbitmq.core.*
import io.github.slg1119.rabbitmq.client.*
import kotlinx.coroutines.test.*
import kotlinx.serialization.json.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
class RabbitServiceTest{
    private fun fake()=FakeTransport(mapOf("GET /api/overview*" to HttpResponseSpec(200,"{}"),"GET /api/queues*" to HttpResponseSpec(200,"[]"),"GET /api/nodes*" to HttpResponseSpec(200,"[]")))
    @Test fun `first poll emits rmq updated with status ok`()=runTest{
        val host=TestHost();val service=RabbitService(host,fake(),backgroundScope)
        assertEquals("ok",service.poll().status);assertEquals("rmq.updated",host.emits.single().first);assertEquals("success",host.statuses.single().tone)
    }
    @Test fun `unreachable produces error and next poll succeeds`()=runTest{
        val host=TestHost();val transport=fake();val service=RabbitService(host,transport,backgroundScope)
        transport.failure=java.io.IOException();assertEquals("error",service.poll().status);transport.failure=null;assertEquals("ok",service.poll().status)
    }
    @Test fun `readOnly mutate refuses`()=runTest{
        val host=TestHost();host.settings.set("readOnly",JsonPrimitive(true));val service=RabbitService(host,fake(),backgroundScope)
        val e=runCatching{service.mutate("test"){error("must not run")}}.exceptionOrNull() as RpcError
        assertEquals("not_permitted",e.code)
    }
    @Test fun `mutate maps ApiError 404`()=runTest{
        val service=RabbitService(TestHost(),fake(),backgroundScope)
        val e=runCatching{service.mutate("test"){throw ApiError("missing",404)}}.exceptionOrNull() as RpcError
        assertEquals("invalid_params",e.code)
    }
    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    @Test fun `mutate triggers a poll`()=runTest{
        val host=TestHost();val service=RabbitService(host,fake(),backgroundScope);service.start();runCurrent()
        val before=host.emits.size;service.mutate("test"){Unit};runCurrent();assertTrue(host.emits.size>before);service.stop()
    }
}
