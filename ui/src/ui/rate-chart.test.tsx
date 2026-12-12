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
    for (const text of ['Rates', 'last 5 min', '5.1/s', '6.4/s', 'peak 8.2/s', 'peak 6.4/s', 'In', 'Out', 'In / Out trend']) assert.ok(view.find({ text }), text)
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

import { QueueSummary } from './details'
import { jobsDetail } from '../fixtures'

test('queue summary hides the change badge at steady depth and shows it when depth moves', async () => {
  const steady = [samples[0], { ...samples[0], t: samples[1].t }]
  const view = await mount({ default: () => <>
    <QueueSummary detail={{ ...jobsDetail, messages: 7 }} samples={steady} showConsumers showRates/>
    <QueueSummary detail={{ ...jobsDetail, messages: 9 }} samples={samples} showConsumers showRates/>
  </> }, { host: mockHost({}) })
  try {
    assert.equal(view.findAll({ text: 'messages' }).length, 2)
    assert.equal(view.find({ text: '0 in 5 min' }), null)
    assert.ok(view.find({ text: '↑ 2 in 5 min' }))
  } finally { await view.unmount() }
})

test('queue summary measures depth changes against the most recent five minutes', async () => {
  const history = [{ ...samples[0], t: 0, messages: 50 }, ...samples]
  const view = await mount({ default: () => <>
    <QueueSummary detail={{...jobsDetail, messages: 9}} samples={history} threshold={8} showConsumers showRates/>
    <QueueSummary detail={{...jobsDetail, messages: 4}} samples={history} showConsumers={false} showRates={false}/>
  </> }, {host: mockHost({})})
  try {
    assert.equal(view.find({text:'↑ 2 in 5 min'})?.props.tone, 'warning')
    assert.equal(view.find({text:'↓ 3 in 5 min'})?.props.tone, 'success')
    assert.equal(view.find({text:'9'})?.props.tone, 'warning')
    assert.equal(view.findAll({text:'—'}).length, 3)
    for (const text of ['messages', 'Ready', 'Unacked', 'Consumers', 'In', 'Out', 'Queue depth trend']) {
      assert.equal(view.findAll({text}).length, 2, text)
    }
  } finally { await view.unmount() }
})
