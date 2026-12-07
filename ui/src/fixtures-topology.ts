// Topology and Admin fixtures for tests and check scenarios.
import { normalizeTopology } from './topology-model'
import type { AdminResult } from './protocol-admin'

export const topology = normalizeTopology({
  exchanges: [
    { name: '', vhost: '/', type: 'direct' }, { name: 'events', vhost: '/', type: 'topic' }, { name: 'jobs.dlx', vhost: '/', type: 'direct' }
  ],
  bindings: [
    { source: '', vhost: '/', destination: 'jobs', destination_type: 'queue', routing_key: 'jobs' },
    { source: '', vhost: '/', destination: 'jobs.dlq', destination_type: 'queue', routing_key: 'jobs.dlq' },
    { source: 'events', vhost: '/', destination: 'jobs', destination_type: 'queue', routing_key: 'job.*' },
    { source: 'events', vhost: '/', destination: 'emails', destination_type: 'queue', routing_key: 'mail.#' },
    { source: 'jobs.dlx', vhost: '/', destination: 'emails.dlq', destination_type: 'queue', routing_key: 'emails' }
  ],
  queues: [
    { name: 'jobs', vhost: '/', messages: 35, consumers: 1, arguments: { 'x-dead-letter-exchange': '', 'x-dead-letter-routing-key': 'jobs.dlq' } },
    { name: 'jobs.dlq', vhost: '/', messages: 20, consumers: 0, arguments: {} },
    { name: 'emails', vhost: '/', messages: 8, consumers: 1, arguments: { 'x-dead-letter-exchange': 'jobs.dlx', 'x-dead-letter-routing-key': 'emails' } },
    { name: 'emails.dlq', vhost: '/', messages: 0, consumers: 0, arguments: {} }
  ]
}, null, 0)

export const adminUsers: AdminResult = { section: 'users', rows: [{ name: 'guest', tags: 'administrator' }, { name: 'app', tags: 'monitoring' }] }
export const adminDenied: AdminResult = { section: 'policies', rows: [], denied: 'Authentication failed (401) for user "app"' }
