// The Flow tab: the live animated flow view (src/flow/view.ts) inside the panel. It draws on a canvas,
// so it needs the html panel's catalog (src/frame/catalog.ts), which adds Mount: a host element for
// imperative DOM. Under orca/testing there is no Mount and the tab says so instead.
import * as orca from 'orca'
import { Row, Text, type OrcaNode } from 'orca'
import { Button, ChipGroup, KitBox } from './kit'
import { render } from '../frame/dom'
import type { FlowToolbarState } from '../flow/view'

type MountProps = { mount: (el: HTMLElement) => (() => void) | void; className?: string }
const Mount = (orca as unknown as { Mount?: (props: MountProps) => OrcaNode }).Mount

export function FlowView({ onOpen }: { onOpen?: (target: {kind: "queue"; vhost: string; name: string}) => void } = {}) {
  return Mount ? <Mount className="flow-host" mount={host => mountFlowTab(host, onOpen)}/> : <Text muted>The live flow view draws in the RabbitMQ html panel.</Text>
}

export function FlowToolbar({ groupBy, onGroupBy, canExpand, onExpand, onCollapse }: FlowToolbarState) {
  return <Row gap="sm" align="center">
    <KitBox className="flow-segment" direction="row"><ChipGroup options={[{ value: 'prefix', label: 'Prefix' }, { value: 'none', label: 'None' }]} value={groupBy} onChange={onGroupBy}/></KitBox>
    <Button size="sm" disabled={!canExpand} onPress={onExpand}>Expand all</Button>
    <Button size="sm" disabled={!canExpand} onPress={onCollapse}>Collapse all</Button>
  </Row>
}

/** Fills the rest of the window below the tab bar, then starts the view; the result stops it. */
function mountFlowTab(host: HTMLElement, onOpen?: (target: {kind: "queue"; vhost: string; name: string}) => void) {
  let stop: (() => void) | undefined
  let closed = false
  const root = document.createElement('div')
  host.append(root)
  void import('../flow/view').then(m => { if (!closed) stop = m.mountFlow(root, (el, state) => render(<FlowToolbar {...state}/>, el), onOpen) }, e => { root.textContent = `The flow view failed to load: ${String(e)}` })
  return () => { closed = true; stop?.() }
}
