import type { Config } from '../model'
import type { Profile } from '../profiles'
import { sqsClient, type FetchLike } from '../sqs/client'
import { CredentialError, createCredentialProvider, type AwsEnv, type CredentialSource } from '../sqs/credentials'
import { sqsProvider } from '../sqs/provider'
import type { BrokerProvider } from './provider'
import { rabbitProvider } from './rabbit'

export type ProviderDeps = { awsEnv: AwsEnv; fetch?: FetchLike }
type AwsSecret = { secretAccessKey: string; sessionToken?: string }

export function credentialSource(profile: Profile, aws: AwsSecret | null): CredentialSource {
  const sqs = profile.sqs
  if (!sqs) throw new CredentialError('invalid_config', profile.name, 'Missing SQS profile settings.')
  if (sqs.auth === 'profile' && sqs.awsProfile) return { kind: 'profile', profile: sqs.awsProfile }
  if (sqs.auth !== 'keys' || !sqs.accessKeyId) {
    throw new CredentialError('invalid_config', profile.name, 'Missing SQS authentication settings.')
  }
  if (!aws?.secretAccessKey) {
    throw new CredentialError('not_found', profile.name, `No secret access key saved for ${profile.name}`)
  }
  return { kind: 'keys', accessKeyId: sqs.accessKeyId, ...aws }
}

export function createProvider(profile: Profile | null, config: Config, secrets: { password: string; aws: AwsSecret | null }, deps: ProviderDeps): BrokerProvider {
  return profile?.kind === 'sqs'
    ? createSqsProfileProvider(profile, secrets.aws, deps)
    : rabbitProvider(config, secrets.password)
}

/** Also supports a single cheap connection probe for saved or draft profile settings. */
export function createSqsProfileProvider(profile: Profile, aws: AwsSecret | null, { awsEnv, fetch = awsEnv.fetch }: ProviderDeps) {
  const credentials = createCredentialProvider(credentialSource(profile, aws), awsEnv)
  const sqs = profile.sqs!
  const config = { ...sqs, cloudwatchRates: sqs.cloudwatchRates ?? false }
  const transport = { fetch, now: awsEnv.now }
  return Object.assign(sqsProvider(config, credentials, transport), {
    async testConnection(): Promise<number> {
      const client = sqsClient(config, credentials, transport)
      const result = await client.call<{ QueueUrls?: string[] }>('ListQueues', { MaxResults: 1 })
      return result.QueueUrls?.length ?? 0
    },
  })
}
