import { assert, mockHost, mount, test } from 'orca/testing'
import { atom, read, set, Tab, Text } from 'orca'
import { ShellFooter, ShellTabs } from './shell'

test('shell tabs include available secondary views and keep the selected panel interactive', async () => {
  const selected = atom('overview')
  const view = await mount({ default: () =>
    <ShellTabs label="Views" value={read(selected)} onChange={v => set(selected, v)} overflowTabs={{
      channels: <Tab value="channels" label="Channels"><Text>Channel list</Text></Tab>,
      cluster: <Tab value="cluster" label="Cluster"><Text>Cluster nodes</Text></Tab>
    }}>
      <Tab value="overview" label="Overview"><Text>Overview content</Text></Tab>
      <Tab value="queues" label="Queues"><Text>Queue list</Text></Tab>
    </ShellTabs>
  }, { host: mockHost({}) })
  try {
    for (const [value, content] of [['channels', 'Channel list'], ['cluster', 'Cluster nodes'], ['queues', 'Queue list']]) {
      await view.select({ label: 'Views' }, value)
      assert.equal(view.valueOf({ label: 'Views' }), value)
      assert.ok(view.find({ type: 'Text', text: content }))
      assert.equal(view.find({ type: 'Text', text: 'Overview content' }), null)
    }
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('shell status keeps refresh, update, pin and optional management link together', async () => {
  const live = atom(true)
  const url = 'https://management.example'
  const view = await mount({ default: () => read(live)
    ? <ShellFooter interval="5" updated={Date.now()} pinned={false} url={url}/>
    : <ShellFooter interval="0" updated={0} pinned/>
  }, { host: mockHost({}) })
  try {
    for (const text of ['Every 5 s', 'Updated', 'Profile not pinned']) assert.ok(view.find({ text }))
    assert.equal(view.find({ type: 'Link', text: 'Management UI ↗' })?.props.href, url)
    set(live, false)
    await view.settled()
    assert.ok(view.find({ text: 'Auto refresh off' }))
    assert.ok(view.find({ text: 'Profile pinned' }))
    assert.equal(view.find({ text: 'Updated' }), null)
    assert.equal(view.find({ type: 'Link' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
