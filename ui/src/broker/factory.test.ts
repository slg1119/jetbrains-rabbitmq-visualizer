import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG } from '../model'
import type { Profile } from '../profiles'
import { CredentialError, type AwsEnv } from '../sqs/credentials'
import { createProvider, credentialSource } from './factory'

const awsEnv: AwsEnv = {
  home: '/fictional', env: {}, now: Date.now, readFile: async () => null,
  fetch: async () => { throw new Error('Unexpected network call') },
  runProcess: async () => { throw new Error('Unexpected process call') },
}
const rabbit: Profile = { id: 'dev', name: 'Dev', url: 'http://broker.test', username: 'guest', vhost: '', readOnly: false }
const keys: Profile = { ...rabbit, kind: 'sqs', sqs: { region: 'us-east-1', auth: 'keys', accessKeyId: 'AKIDEXAMPLE' } }
const aws = { secretAccessKey: 'fictional-secret', sessionToken: 'fictional-session' }

test('factory retains RabbitMQ for a saved RabbitMQ profile and the default profile', () => {
  for (const profile of [rabbit, null]) {
    assert.equal(createProvider(profile, DEFAULT_CONFIG, { password: 'guest', aws: null }, { awsEnv }).kind, 'rabbitmq')
  }
})

test('factory uses saved AWS keys and session token for an SQS keys profile', () => {
  assert.equal(createProvider(keys, DEFAULT_CONFIG, { password: '', aws }, { awsEnv }).kind, 'sqs')
  assert.deepEqual(credentialSource(keys, aws), { kind: 'keys', accessKeyId: 'AKIDEXAMPLE', ...aws })
})

test('SQS profile authentication selects the named shared AWS profile', () => {
  const profile: Profile = { ...keys, sqs: { region: 'us-east-1', auth: 'profile', awsProfile: 'development' } }
  assert.deepEqual(credentialSource(profile, null), { kind: 'profile', profile: 'development' })
})

test('SQS keys authentication reports a missing saved secret', () => {
  assert.throws(() => credentialSource(keys, null), error => error instanceof CredentialError &&
    error.code === 'not_found' && error.message === 'No secret access key saved for Dev')
})
