// The standalone flow page (src/flow/index.html): the same view as the panel's Flow tab, on the whole
// page. scripts/flow-demo.mjs serves it with ?demo on the fictional broker in ./fixtures.
import { mountFlow } from './view'

const stop = mountFlow(document.getElementById('app')!)
window.addEventListener('pagehide', stop)
