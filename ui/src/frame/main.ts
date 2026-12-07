// Starts the RabbitMQ panel in its html frame: loads persisted panel state, then runs the panel
// module (src/panel.tsx) the way Orca runs a components panel: setup(ctx), then its default export.
import { loadPersisted, createContext, mount, watchTheme } from './orca.ts'

async function main() {
  await loadPersisted()
  const panel = await import('../panel.tsx')
  const { ctx, close } = createContext('dashboard')
  watchTheme()
  const cleanup = panel.setup(ctx)
  mount(panel.default, document.getElementById('root')!)
  window.addEventListener('pagehide', () => { try { cleanup?.() } finally { close() } })
}

main().catch(error => {
  console.error(error)
  const root = document.getElementById('root')
  if (root) root.textContent = `The RabbitMQ panel failed to start: ${error instanceof Error ? error.message : String(error)}`
})
