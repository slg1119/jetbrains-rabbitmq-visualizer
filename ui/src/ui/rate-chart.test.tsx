import { assert, mockHost, mount, test } from 'orca/testing'
import { QueueRates } from './rate-chart'
import type { QueueSample } from './overview-model'

const samples: QueueSample[] = [
  { t: 1000, messages: 7, ready: 7, unacked: 0, publishRate: 8.2, deliverRate: 3 },
  { t: 301000, messages: 9, ready: 9, unacked: 0, publishRate: 5.1, deliverRate: 6.4 },
]

test('queue rates shows both series, current rates and sample peaks', async () => {
  const view = await mount({ default: () => <QueueRates samples={samples} publishRate={5.1} deliverRate={6.4}/> }, { host: mockHost({}) })
  try {
    for (const text of ['Rates', 'last 5 min', 'in 5.1/s · out 6.4/s', 'peak in 8.2/s · peak out 6.4/s', 'In', 'Out', 'In / Out trend']) assert.ok(view.find({ text }), text)
    assert.equal(view.find({ text: 'Collecting samples…' }), null)
  } finally { await view.unmount() }
})

test('queue rates waits for two samples', async () => {
  const view = await mount({ default: () => <QueueRates samples={samples.slice(0, 1)} publishRate={5.1} deliverRate={6.4}/> }, { host: mockHost({}) })
  try {
    assert.ok(view.find({ text: 'Collecting samples…' }))
    assert.equal(view.find({ text: 'In / Out trend' }), null)
  } finally { await view.unmount() }
})
