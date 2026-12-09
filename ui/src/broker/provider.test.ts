import { assert, test } from 'orca/testing'
import { fetchRaw } from '../client'
import { DEFAULT_CONFIG } from '../model'
import { RABBIT_CAPABILITIES, requireCapability } from './provider'
import { rabbitProvider } from './rabbit'

test('requireCapability rejects an unsupported SQS feature', () => {
  const provider = { kind: 'sqs' as const, capabilities: { ...RABBIT_CAPABILITIES, topology: false } }
  assert.throws(() => requireCapability(provider, 'topology', 'Topology'), error =>
    error instanceof Error && 'code' in error && error.code === 'invalid_params' &&
    error.message === 'Topology is not available for SQS profiles.')
})

test('requireCapability accepts a supported feature', () => {
  requireCapability({ kind: 'rabbitmq', capabilities: RABBIT_CAPABILITIES }, 'topology', 'Topology')
})

test('RabbitMQ provider polls the same URLs as the management client', async () => {
  const original = globalThis.fetch
  const paths: string[] = []
  const config = { ...DEFAULT_CONFIG, url: 'http://broker.test:15672', vhost: '/' }
  globalThis.fetch = async input => {
    const url = new URL(String(input))
    paths.push(url.pathname + url.search)
    return new Response(url.pathname === '/api/overview' ? '{}' : '[]')
  }
  try {
    await fetchRaw(config, 'pw')
    const expected = paths.splice(0)
    assert.equal(expected.length, 3)
    await rabbitProvider(config, 'pw').fetchRaw()
    assert.deepEqual(paths, expected)
  } finally {
    globalThis.fetch = original
  }
})

test('RabbitMQ capabilities enable every feature except move tasks, FIFO and CloudWatch rates', () => {
  assert.deepEqual(RABBIT_CAPABILITIES, {
    topology: true, flow: true, cluster: true, connections: true, admin: true,
    tap: true, stream: true, exchanges: true, definitions: true, consumers: true,
    xDeath: true, moveTasks: false, fifo: false, cloudwatchRates: false
  })
})
