import { assert, mockHost, mount, test } from 'orca/testing'
import { atom, read, set } from 'orca'
import { ActionRow, AreaChart, Badge, Button, ChipGroup, HeroCard, ListRow, MenuButton, SectionHeader, Spark, Stat } from './kit'

test('design kit renders content, charts and interactive rows', async () => {
  let opened = 0, acted = 0, deleted = 0
  const view = await mount({ default: () => <>
    <SectionHeader title="Queues" aside="Top 5"/>
    <ListRow title="orders" meta="2 consumers" badges={<Badge tone="warning">over 500</Badge>} trailing={<Spark values={[1, 2, 4]}/>} onPress={() => opened++}/>
    <ActionRow tone="danger" title="Dead letters" detail="3 messages" action={{ label: 'Redrive', primary: true, onPress: () => acted++ }}/>
    <HeroCard status="Backlog growing" headline="500 messages" detail="Check queue depth" stats={[{ value: 3, label: 'in/s' }]} values={[1, 4]}/>
    <Stat label="out/s" value={2}/>
    <AreaChart series={[{ label: 'In', values: [1, 2], tone: 'accent' }, { label: 'Out', values: [2, 1], tone: 'neutral' }]} axis={['09:00', '10:00']}/>
    <Button variant="danger" onPress={() => deleted++}>Delete</Button>
  </> }, { host: mockHost({}) })
  try {
    for (const text of ['Queues', 'Top 5', '2 consumers', 'over 500', 'Queue trend', 'Dead letters', '3 messages', 'Backlog growing', '500 messages', 'Check queue depth', 'in/s', 'out/s', 'In', 'Out', '09:00', '10:00']) assert.ok(view.find({ text }), text)
    await view.press({ type: 'Button', text: 'orders' })
    await view.press({ type: 'Button', text: 'Redrive' })
    await view.press({ type: 'Button', text: 'Delete' })
    assert.deepEqual([opened, acted, deleted], [1, 1, 1])
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})

test('chips change the selected filter and menu actions close the popup', async () => {
  const selected = atom('all')
  let calls = 0
  const view = await mount({ default: () => <>
    <ChipGroup options={[{ label: 'All', value: 'all', count: 5 }, { label: 'DLQ', value: 'dlq', count: 2 }]} value={read(selected)} onChange={v => set(selected, v)}/>
    <MenuButton label="More" items={[{ label: 'Admin', checked: true, onPress: () => calls++ }]}/>
  </> }, { host: mockHost({}) })
  try {
    await view.press({ type: 'Button', text: 'DLQ 2' })
    assert.equal(view.find({ type: 'Button', text: 'DLQ 2' })?.props.variant, 'solid')
    assert.equal(view.find({ type: 'Button', text: 'Admin' }), null)
    await view.press({ type: 'Button', text: 'More' })
    await view.press({ type: 'Button', text: 'Admin' })
    assert.equal(calls, 1)
    assert.equal(view.find({ type: 'Button', text: 'Admin' }), null)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
