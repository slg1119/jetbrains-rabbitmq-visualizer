import { assert, mockHost, mount, test } from 'orca/testing'
import * as panel from '../panel'
import { healthy, warning, jobsDetail } from '../fixtures'
import type { PublishRequest, PeekResult } from '../actions'
import type { RedriveRequest } from '../message-tools'

const host = (extra: Record<string, (input: never) => unknown> = {}, results: Record<string, unknown> = {}) => mockHost({
  results: results as never,
  requests: { 'rmq.snapshot': () => healthy, 'rmq.refresh': () => healthy, 'rmq.queue': () => jobsDetail, ...extra } as never
})
async function openJobs(view: Awaited<ReturnType<typeof mount>>) {
  await view.select({ label: 'Queue Visualizer views' }, 'queues')
  await view.press({type:'Button',text:'jobs'})
}

test('redrive loads the detected target and needs a two-step confirm', async () => {
  const moves: RedriveRequest[] = []
  const view = await mount(panel, { host: host({
    'rmq.redriveTargets': () => ({ queues: ['emails', 'jobs.src'], suggested: 'jobs.src', reason: 'dead-letter-routing-key', shovel: false }),
    'rmq.redrive': (input: RedriveRequest) => { moves.push(input); return { moved: 3, failed: 0, returned: 0, method: 'republish' } }
  }) })
  try {
    await openJobs(view)
    await view.press({label:'Queue actions'})
    await view.press({text:'Redrive messages'})
    assert.ok(view.find({ text: /Detected source: jobs\.src/ }))
    assert.equal(view.valueOf({ label: 'Target queue' }), 'jobs.src')
    await view.type({ label: 'Messages to move' }, '3', { replace: true })
    await view.press({ type: 'Button', text: 'Move messages' })
    assert.equal(moves.length, 0)
    await view.press({ type: 'Button', text: 'Cancel' })
    assert.equal(view.find({ text: 'Confirm move 3 messages to jobs.src' }), null)
    await view.select({ label: 'Target queue' }, 'emails')
    await view.press({ type: 'Button', text: 'Move messages' })
    await view.press({ type: 'Button', text: 'Confirm move 3 messages to emails' })
    assert.deepEqual(moves, [{ vhost: '/', from: 'jobs', to: 'emails', count: 3, stripXDeath: true }])
    assert.ok(view.find({ text: 'Moved 3 messages to emails.' }))
    await view.type({ label: 'Messages to move' }, 'lots', { replace: true })
    assert.equal(view.find({ type: 'Button', text: 'Move messages' })?.disabled, true)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('templates save and load the publish form; recent publishes load and resend', async () => {
  const sent: PublishRequest[] = []
  const view = await mount(panel, { host: host({ 'rmq.publish': (input: PublishRequest) => { sent.push(input); return { sent: 1, routed: 1, unrouted: 0 } } }) })
  try {
    await openJobs(view)
    await view.press({text:'Publish'})
    await view.toggle({ label: 'Delivery mode: persistent' })
    await view.type({ label: 'Headers' }, 'tenant=acme')
    await view.type({ label: 'Properties' }, 'content_type=application/json')
    await view.type({ label: 'Payload' }, '{"id":1}')
    await view.type({ label: 'Template name' }, 'job-a')
    await view.press({ type: 'Button', text: 'Save as template' })
    const stored = view.persisted.plugin.publishTemplates as Record<string, { name: string; payload: string }[]>
    assert.equal(stored['queue://jobs'][0].name, 'job-a')
    assert.equal(stored['queue://jobs'][0].payload, '{"id":1}')
    await view.type({ label: 'Payload' }, 'changed', { replace: true })
    await view.type({ label: 'Headers' }, '', { replace: true })
    await view.toggle({ label: 'Delivery mode: persistent' })
    await view.select({ label: 'Templates' }, 'queue://jobs\u0000job-a')
    assert.equal(view.valueOf({ label: 'Payload' }), '{"id":1}')
    assert.equal(view.valueOf({ label: 'Headers' }), 'tenant=acme')
    assert.equal(view.find({ label: 'Delivery mode: persistent' })?.props.checked, true)

    await view.press({ type: 'Button', text: 'Publish message' })
    assert.equal(sent.length, 1)
    await view.type({ label: 'Payload' }, 'other', { replace: true })
    await view.toggle({ label: 'Recent' })
    await view.press({ type: 'Button', text: 'Load' })
    assert.equal(view.valueOf({ label: 'Payload' }), '{"id":1}')
    await view.press({ type: 'Button', text: 'Resend' })
    assert.equal(sent.length, 2)
    assert.deepEqual(sent[1], sent[0])
    const history = view.persisted.plugin.publishHistory as Record<string, unknown[]>
    assert.equal(history['queue://jobs'].length, 2)

    await view.press({ type: 'Button', text: 'Delete template' })
    assert.equal(view.find({ label: 'Templates' }), null)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

const three: PeekResult = { remaining: 3, messages: ['alpha', 'beta', 'gamma'].map((word, i) => ({
  payload: `{"id":${i + 1},"word":"${word}"}`, encoding: 'string' as const, bytes: 20, redelivered: false, exchange: '', routingKey: 'jobs', properties: {}, remaining: 2 - i
})) }

test('the filter narrows message cards and export saves the matches after a press', async () => {
  const fetches: unknown[] = []
  const view = await mount(panel, { host: host({
    'rmq.peek': () => three,
    'rmq.searchFetch': (input: never) => { fetches.push(input); return three }
  }, { 'files.saveAs': { status: 'saved' } }) })
  try {
    await openJobs(view)
    await view.press({text:'Peek'})
    await view.press({ type: 'Button', text: 'Get messages' })
    assert.equal(view.findAll({ type: 'CodeView' }).length, 3)
    await view.press({label:'Queue actions'})
    await view.press({text:'Search / export'})
    await view.type({ label: 'Filter messages' }, 'BETA')
    assert.ok(view.find({ text: '1 of 3 match' }))
    assert.equal(view.findAll({ type: 'CodeView' }).length, 1)
    assert.ok(view.find({ type:'CodeView', label:'Message 2 payload' }))
    await view.type({ label: 'Filter messages' }, '/"id":[13],/', { replace: true })
    assert.ok(view.find({ text: '2 of 3 match' }))
    await view.type({ label: 'Filter messages' }, '/(/', { replace: true })
    assert.ok(view.find({ text: /Invalid regular expression/ }))
    assert.equal(view.findAll({ type: 'CodeView' }).length, 3)
    await view.type({ label: 'Filter messages' }, 'gamma', { replace: true })

    await view.press({ type: 'Button', text: 'Export JSON' })
    const saves = view.host.callsOf('files.saveAs') as { suggestedName: string; mimeType: string; data: string }[]
    assert.equal(saves.length, 1)
    assert.equal(saves[0].suggestedName, 'jobs-messages.json')
    assert.equal(saves[0].mimeType, 'application/json')
    const data = JSON.parse(saves[0].data)
    assert.equal(data.count, 1)
    assert.equal(data.filter, 'gamma')
    assert.equal(data.messages[0].payload, '{"id":3,"word":"gamma"}')
    assert.ok(view.find({ text: 'Exported 1 message.' }))

    await view.toggle({ label: 'Fetch for search (up to 500)' })
    assert.ok(view.find({ text: /redelivered flag/ }))
    await view.type({ label: 'Messages' }, '300', { replace: true })
    await view.press({ type: 'Button', text: 'Get messages' })
    assert.deepEqual(fetches, [{ vhost: '/', queue: 'jobs', count: 300 }])
    await view.press({text:'Ack'})
    assert.equal(view.find({ label: 'Fetch for search (up to 500)' })?.props.disabled, true)
    assert.deepEqual(view.errors, [])
    assert.deepEqual(view.refusals, [])
  } finally { await view.unmount() }
})

test('opening a DLQ loads reasons and confirms moving to a same-vhost queue', async () => {
  const calls: unknown[] = [], moves: unknown[] = []
  const dlq = {...jobsDetail,name:'jobs.dlq',messages:20,consumers:0}
  const view = await mount(panel,{host:host({
    'rmq.snapshot':()=>warning,'rmq.refresh':()=>warning,'rmq.queue':()=>dlq,
    'rmq.dlqSummary':(input:unknown)=>{calls.push(input);return {reasons:[{reason:'rejected',count:12}],sources:[{queue:'jobs',exchange:'',routingKeys:[],count:12}],oldest:Date.UTC(2026,0,1),newest:null,total:12}},
    'rmq.redriveTargets':()=>({queues:['jobs'],suggested:'jobs',reason:'name',shovel:false}),
    'rmq.moveMessages':(input:unknown)=>{moves.push(input);return {moved:10,failed:0,returned:0,method:'republish'}}
  })})
  try {
    await view.select({label:'Queue Visualizer views'},'queues')
    await view.press({type:'Button',text:'jobs.dlq'})
    assert.deepEqual(calls,[{vhost:'/',queue:'jobs.dlq'}])
    assert.ok(view.find({text:'rejected'}))
    await view.press({label:'DLQ actions'})
    await view.press({text:'Move to…'})
    await view.toggle({label:'Move to…'})
    await view.select({label:'Destination queue'},'jobs')
    await view.press({type:'Button',text:'Move to…'})
    assert.equal(moves.length,0)
    await view.press({type:'Button',text:'Confirm move 10 messages to jobs'})
    assert.deepEqual(moves,[{vhost:'/',source:'jobs.dlq',destination:'jobs',count:10}])
    assert.ok(view.find({text:'Moved 10 messages to jobs.'}))
  } finally {await view.unmount()}
})
