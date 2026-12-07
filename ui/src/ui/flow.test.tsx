import { atom, read, set } from 'orca'
import { assert, mockHost, mount, test } from 'orca/testing'
import { FlowToolbar } from './flow'

test('flow toolbar switches grouping and exposes the group actions', async () => {
  const grouping = atom<'prefix' | 'none'>('prefix')
  let expanded = 0, collapsed = 0
  const view = await mount({ default: () => <FlowToolbar groupBy={read(grouping)} canExpand={read(grouping) === 'prefix'} onGroupBy={value => set(grouping, value)} onExpand={() => expanded++} onCollapse={() => collapsed++}/> }, { host: mockHost({}) })
  try {
    assert.equal(view.find({ type: 'Button', text: 'Prefix' })?.props.variant, 'solid')
    await view.press({ type: 'Button', text: 'Expand all' })
    await view.press({ type: 'Button', text: 'Collapse all' })
    assert.deepEqual([expanded, collapsed], [1, 1])
    await view.press({ type: 'Button', text: 'None' })
    assert.equal(view.find({ type: 'Button', text: 'None' })?.props.variant, 'solid')
    assert.equal(view.find({ type: 'Button', text: 'Expand all' })?.props.disabled, true)
    assert.equal(view.find({ type: 'Button', text: 'Collapse all' })?.props.disabled, true)
    assert.deepEqual(view.errors, [])
  } finally { await view.unmount() }
})
