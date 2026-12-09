package io.github.slg1119.rabbitmq.broker

import io.github.slg1119.rabbitmq.aws.CredentialErrorCode
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.aws.CredentialSource
import io.github.slg1119.rabbitmq.aws.systemAwsEnv
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.core.Config
import io.github.slg1119.rabbitmq.domain.Profile
import io.github.slg1119.rabbitmq.domain.Resolved
import io.github.slg1119.rabbitmq.service.Active
import io.github.slg1119.rabbitmq.service.AwsSecret
import io.github.slg1119.rabbitmq.service.ProfileConnection
import io.github.slg1119.rabbitmq.sqs.SqsProfileFields
import io.github.slg1119.rabbitmq.sqs.SqsProvider
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ProviderFactoryTest {
    private val transport = HttpTransport { error("Factory must not make HTTP requests") }
    private val deps = ProviderDeps(ManagementClient(transport), systemAwsEnv(transport), transport)
    private val connection = ProfileConnection(Config(), "guest", false, Active(Resolved.Default, false, null))
    private val profile = Profile(
        id = "sandbox", name = "Sandbox", kind = SQS,
        url = "", username = "", vhost = "", readOnly = false,
        sqs = SqsProfileFields("us-east-1", "keys", accessKeyId = "AKIDEXAMPLE", cloudwatchRates = true),
    )

    @Test fun `default and saved RabbitMQ profiles build Rabbit providers`() {
        assertInstanceOf(RabbitProvider::class.java, createProvider(null, connection, null, deps))
        assertInstanceOf(RabbitProvider::class.java, createProvider(profile.copy(kind = RABBITMQ, sqs = null), connection, null, deps))
    }

    @Test fun `SQS key auth uses the saved secret and CloudWatch capability`() {
        val secret = AwsSecret("fictional-key", "fictional-token")
        assertEquals(CredentialSource.Keys("AKIDEXAMPLE", "fictional-key", "fictional-token"), credentialSource(profile, secret))
        val provider = createProvider(profile, connection, secret, deps)
        assertInstanceOf(SqsProvider::class.java, provider)
        assertTrue(provider.capabilities.cloudwatchRates)
    }

    @Test fun `named AWS profile auth needs no stored secret`() {
        val named = profile.copy(sqs = SqsProfileFields("us-east-1", "profile", awsProfile = "sandbox"))
        assertEquals(CredentialSource.Profile("sandbox"), credentialSource(named, null))
        assertEquals(SQS, createProvider(named, connection, null, deps).kind)
    }

    @Test fun `missing AWS key secret fails with the profile name`() {
        val error = assertThrows(CredentialException::class.java) { createProvider(profile, connection, null, deps) }
        assertEquals(CredentialErrorCode.NOT_FOUND, error.code)
        assertEquals("No secret access key saved for Sandbox", error.message)
    }
}
