import { assert, mockHost, mount, test } from 'orca/testing'
import { clusterView } from '../cluster-model'
import { healthy, links, sqsSnapshot } from '../fixtures'
import * as panel from '../panel'
import type { LinksResult } from '../protocol-links'

const views = { label: 'Queue Visualizer views' }
const empty: LinksResult = {
  shovels: { available: true, rows: [] },
  federation: { available: true, rows: [] }
}

function linkPanel(request: (input: { vhost?: string }) => LinksResult) {
  const data = clusterView([{ name: 'rabbit@a' }], [])
  const host = mockHost({ settings: { readOnly: true }, requests: {
    'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy,
    'rmq.cluster': () => data, 'rmq.links': request
  } })
  return mount(panel, { host })
}

test('Cluster loads read-only link status on open and refresh, once per refresh', async () => {
  const requests: unknown[] = []
  const view = await linkPanel(input => { requests.push(input); return requests.length === 1 ? links : empty })
  try {
    assert.deepEqual(requests, [])
    await view.select(views, 'cluster')
    for (const text of ['Shovels & federation', 'Shovels', 'Federation links', '2 shovels running, 1 terminated · 1 federation link',
      'archive-orders', 'queue orders.created → exchange archive (orders.created) @ west.example',
      'east → orders', 'rabbit@shop-b', 'retry-orders']) assert.ok(view.find({ text }), text)
    assert.equal(view.find({ type: 'Badge', text: 'running' })?.props.tone, 'success')
    assert.equal(view.find({ type: 'Badge', text: 'terminated' })?.props.tone, 'danger')
    assert.equal(view.find({ text: 'Destination queue is unavailable.' })?.props.tone, 'danger')
    assert.equal(view.findAll({ type: 'RelativeTime' }).filter(t => t.props.format === 'short').length, 4)
    await view.rerender()
    assert.deepEqual(requests, [{}])
    await view.press({ label: 'Refresh now' })
    assert.deepEqual(requests, [{}, {}])
    assert.ok(view.find({ text: 'No shovels.' }))
    assert.ok(view.find({ text: 'No federation links.' }))
    assert.equal(view.find({ text: 'archive-orders' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('Links distinguish disabled plugins from enabled empty lists', async () => {
  const view = await linkPanel(() => ({
    shovels: { available: false, rows: [] }, federation: { available: false, rows: [] }
  }))
  try {
    await view.select(views, 'cluster')
    for (const name of ['Shovel', 'Federation']) {
      assert.equal(view.find({ text: name + ' plugin is not enabled on this broker.' })?.props.muted, true)
    }
    assert.equal(view.find({ text: 'No shovels.' }), null)
    assert.equal(view.find({ text: 'No federation links.' }), null)
  } finally { await view.unmount() }
})

test('Links display starting, failed and shutdown federation links alongside a disabled shovel plugin', async () => {
  const view = await linkPanel(() => ({
    shovels: { available: false, rows: [] },
    federation: { available: true, rows: [
      { upstream: 'west', vhost: '/', type: 'queue', target: 'jobs', status: 'error', error: 'Upstream connection refused' },
      { upstream: 'north', vhost: '/', type: 'queue', target: 'emails', status: 'starting', timestamp: '2026-12-11 9:04:00' },
      { upstream: 'south', vhost: '/', type: 'exchange', target: 'orders', status: 'shutdown', timestamp: 'unknown' }
    ] }
  }))
  try {
    await view.select(views, 'cluster')
    assert.ok(view.find({ text: '3 federation links' }))
    assert.ok(view.find({ text: 'Shovel plugin is not enabled on this broker.' }))
    assert.ok(view.find({ text: 'west → jobs' }))
    assert.equal(view.find({ type: 'Badge', text: 'starting' })?.props.tone, 'warning')
    assert.equal(view.find({ type: 'Badge', text: 'error' })?.props.tone, 'danger')
    assert.equal(view.find({ type: 'Badge', text: 'shutdown' })?.props.tone, 'neutral')
    assert.equal(view.find({ text: 'Upstream connection refused' })?.props.tone, 'danger')
    const ages = view.findAll({ type: 'RelativeTime' }).filter(t => t.props.format === 'short')
    assert.deepEqual(ages.map(t => t.props.at), [new Date(2026, 11, 11, 9, 4).getTime()])
  } finally { await view.unmount() }
})

test('Links request failure leaves the other Cluster sections usable and can recover on refresh', async () => {
  let fail = true
  const view = await linkPanel(() => {
    if (fail) throw new Error('Access denied at amqp://example:private@east.test')
    return links
  })
  try {
    await view.select(views, 'cluster')
    assert.ok(view.find({ text: 'Cluster nodes' }))
    assert.equal(view.find({ type: 'Text', text: /Access denied/ })?.props.tone, 'danger')
    assert.equal(view.find({ text: /private/ }), null)
    fail = false
    await view.press({ label: 'Refresh now' })
    assert.equal(view.find({ text: /Access denied/ }), null)
    assert.ok(view.find({ text: 'archive-orders' }))
  } finally { await view.unmount() }
})

test('SQS hides links and skips the request even with a persisted Cluster tab', async () => {
  let calls = 0
  const host = mockHost({ requests: {
    'rmq.snapshot': () => sqsSnapshot, 'rmq.refresh': () => sqsSnapshot,
    'rmq.links': () => { calls++; return links }
  } })
  const view = await mount(panel, { host, persisted: { plugin: { activeTab: 'cluster' } } })
  try {
    assert.equal(view.valueOf(views), 'overview')
    assert.equal(view.find({ text: 'Shovels & federation' }), null)
    assert.equal(view.find({ text: 'Cluster' }), null)
    assert.equal(calls, 0)
  } finally { await view.unmount() }
})
