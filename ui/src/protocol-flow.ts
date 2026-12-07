// Panel ↔ worker request for the live flow view (src/flow/). Read only.
// Merges into src/protocol.ts's PluginRequests. Shapes live in src/flow-model.ts (no imports).
import type { FlowGraph, FlowRequest } from './flow-model'

export type { FlowGraph, FlowNode, FlowEdge, FlowNodeKind, FlowEdgeKind, FlowTone, FlowRequest } from './flow-model'

declare module 'orca' {
  interface PluginRequests {
    /**
     * One tick of the live flow graph: producers → exchanges → queues → consumers with msg/s on
     * every edge, top `maxNodes` (default 40) kept and the rest collapsed into "+N more" nodes.
     * `vhost` omitted reads the configured vhost, else every vhost. GET requests only.
     */
    'rmq.flow': { input: FlowRequest | undefined; output: FlowGraph }
  }
}
