package io.github.slg1119.rabbitmq.broker

import io.github.slg1119.rabbitmq.aws.AwsEnv
import io.github.slg1119.rabbitmq.aws.CredentialErrorCode
import io.github.slg1119.rabbitmq.aws.CredentialException
import io.github.slg1119.rabbitmq.aws.CredentialProvider
import io.github.slg1119.rabbitmq.aws.CredentialSource
import io.github.slg1119.rabbitmq.client.HttpTransport
import io.github.slg1119.rabbitmq.client.ManagementClient
import io.github.slg1119.rabbitmq.domain.Profile
import io.github.slg1119.rabbitmq.domain.profileKind
import io.github.slg1119.rabbitmq.service.AwsSecret
import io.github.slg1119.rabbitmq.service.ProfileConnection
import io.github.slg1119.rabbitmq.sqs.SqsClient
import io.github.slg1119.rabbitmq.sqs.SqsClientConfig
import io.github.slg1119.rabbitmq.sqs.SqsConnectionConfig
import io.github.slg1119.rabbitmq.sqs.SqsProvider
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

data class ProviderDeps(val rabbitClient: ManagementClient, val awsEnv: AwsEnv, val transport: HttpTransport)

fun credentialSource(profile: Profile, aws: AwsSecret?): CredentialSource {
    val sqs = profile.sqs ?: throw CredentialException(
        CredentialErrorCode.INVALID_CONFIG, "Missing SQS profile settings.", profile.name,
    )
    if (sqs.auth == "profile" && !sqs.awsProfile.isNullOrEmpty()) return CredentialSource.Profile(sqs.awsProfile)
    if (sqs.auth != "keys" || sqs.accessKeyId.isNullOrEmpty()) {
        throw CredentialException(CredentialErrorCode.INVALID_CONFIG, "Missing SQS authentication settings.", profile.name)
    }
    if (aws == null || aws.secretAccessKey.isEmpty()) {
        throw CredentialException(CredentialErrorCode.NOT_FOUND, "No secret access key saved for ${profile.name}", profile.name)
    }
    return CredentialSource.Keys(sqs.accessKeyId, aws.secretAccessKey, aws.sessionToken)
}

fun createProvider(profile: Profile?, connection: ProfileConnection, aws: AwsSecret?, deps: ProviderDeps): BrokerProvider {
    if (profile == null || profileKind(profile) != SQS) {
        return RabbitProvider(deps.rabbitClient, connection.config, connection.password)
    }
    return sqsProfileProvider(profile, aws, deps).provider
}

internal suspend fun probeSqsProfile(profile: Profile, aws: AwsSecret?, deps: ProviderDeps): Int {
    val probe = sqsProfileProvider(profile, aws, deps)
    val result = probe.client.call("ListQueues", buildJsonObject { put("MaxResults", 1) })
    return (result["QueueUrls"] as? JsonArray)?.size ?: 0
}

private data class SqsProfileProvider(val provider: SqsProvider, val client: SqsClient)

private fun sqsProfileProvider(profile: Profile, aws: AwsSecret?, deps: ProviderDeps): SqsProfileProvider {
    val credentials = CredentialProvider(credentialSource(profile, aws), deps.awsEnv)
    val sqs = requireNotNull(profile.sqs)
    val config = SqsConnectionConfig(sqs.region, sqs.endpoint, sqs.queuePrefix, sqs.cloudwatchRates ?: false)
    val client = SqsClient(SqsClientConfig(config.region, config.endpoint), credentials, deps.transport, deps.awsEnv::now)
    return SqsProfileProvider(SqsProvider(config, client, deps.awsEnv::now), client)
}
