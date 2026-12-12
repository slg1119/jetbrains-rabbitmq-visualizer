// README media: captures the panel from the fixture DevServer (fictional data only) with the IDE's
// New UI dark colors, then renders the compositions in assets/src into assets/*.png.
//   node scripts/shoot-media.mjs            # shoot panel captures + render everything
//   node scripts/shoot-media.mjs render     # only re-render assets/src (reuses build/media)
// Needs: ui/node_modules (cd ui && npm ci && npx playwright install chromium) and JDK 21.
import { spawn } from 'node:child_process';
import { mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { build } from '../ui/node_modules/esbuild/lib/main.js';
import { chromium } from '../ui/node_modules/playwright/index.mjs';
import { seedStorage } from './media-seed.mjs';

const root = new URL('..', import.meta.url).pathname;
process.chdir(root);
const PORT = 47707, BASE = `http://127.0.0.1:${PORT}/`, SHOTS = 'build/media';
// IntelliJ New UI Dark, as ThemeSync sends it to the JCEF panel.
const THEME = { background: '#2b2d30', foreground: '#dfe1e5', card: '#1e1f22', border: '#43454a', muted: '#393b40', 'muted-foreground': '#868a91',
  primary: '#3574f0', 'primary-foreground': '#ffffff', accent: '#2e436e', ring: '#3574f0', destructive: '#e55765', warning: '#d6ae58', success: '#5fad65' };
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function startDevServer() {
  seedStorage('build/devserver');
  const child = spawn('./gradlew', ['runDevServer', '--no-daemon', '--offline', '-q', `--args=--fixtures --port ${PORT}`], { stdio: 'ignore', detached: true });
  for (let i = 0; i < 180 && child.exitCode === null; i++) { try { if ((await fetch(BASE)).ok) return child; } catch {} await sleep(1000); }
  stopDevServer(child);
  throw new Error('DevServer did not start');
}

function stopDevServer(child) {
  try { process.kill(-child.pid); } catch (error) { if (error.code !== 'ESRCH') throw error; }
}

async function serveSqsFixture(ctx) {
  const outfile = `${SHOTS}/sqs-fixture.mjs`;
  await build({ entryPoints: ['ui/src/fixtures.ts'], bundle: true, format: 'esm', outfile, logLevel: 'error' });
  const { sqsSnapshot, sqsQueueDetail } = await import(new URL(outfile, new URL('..', import.meta.url)).href);
  const task = { sourceQueue: 'orders-dlq', taskHandle: 'demo-task', startedAt: Date.now(), status: 'RUNNING', moved: 3, toMove: 12 };
  await ctx.route('**/rpc', async route => {
    const { method, params } = route.request().postDataJSON();
    if (method !== 'plugin.request') return route.fallback();
    let value;
    switch (params.name) {
      case 'rmq.snapshot':
      case 'rmq.refresh': value = sqsSnapshot; break;
      case 'rmq.queue': value = sqsQueueDetail(params.input.name); break;
      case 'rmq.moveTasks': value = { tasks: [task] }; break;
      default: return route.fallback();
    }
    await route.fulfill({ json: { ok: true, value } });
  });
  await ctx.route('**/events', route => route.fulfill({
    headers: { 'content-type': 'text/event-stream' }, body: 'retry: 3600000\n\n',
  }));
}

// The fixture snapshot, read from the DevServer's own event stream.
async function firstSnapshot() {
  const res = await fetch(BASE + 'events'); const reader = res.body.getReader(), dec = new TextDecoder(); let text = '';
  for (;;) {
    const { value, done } = await reader.read(); if (done) throw new Error('no snapshot event');
    text += dec.decode(value, { stream: true });
    const event = text.split('\n\n').slice(0, -1).find(e => e.includes('"rmq.updated"'));
    if (event) { reader.cancel().catch(() => {}); return JSON.parse(event.replace(/^data: /, '')).payload.payload; }
  }
}
// 60 snapshots: each queue's depth drifts on its own wave and ends at the fixture value.
function burst(snap, n = 60) {
  const now = Date.now(); let out = 'retry: 3600000\n\n';
  for (let i = 0; i < n; i++) {
    const k = (n - 1 - i) / (n - 1); // 1 → 0
    const s = structuredClone(snap); s.fetchedAt = now - (n - 1 - i) * 5000;
    s.queues = s.queues.map((q, j) => {
      if (!q.messages) return q;
      const wave = Math.sin(i / (4.5 + (j % 4)) + j * 1.7) * 0.16 + Math.sin(i / 2.4 + j) * 0.025;
      const drift = q.isDlq ? -0.45 * k : (j % 3 === 1 ? -0.3 * k : 0.12 * k);
      const m = i === n - 1 ? q.messages : Math.max(0, Math.round(q.messages * (1 + drift + wave * (1 - 0.4 * k))));
      return { ...q, messages: m, ready: Math.max(0, m - (q.unacked || 0)) };
    });
    out += `data: ${JSON.stringify({ channel: 'plugin', payload: { event: 'rmq.updated', payload: s } })}\n\n`;
  }
  return out;
}

async function shoot() {
  mkdirSync(SHOTS, { recursive: true });
  const server = await startDevServer();
  let browser;
  try {
    browser = await chromium.launch();
    const ctx = await browser.newContext({ viewport: { width: 460, height: 1000 }, deviceScaleFactor: 2, colorScheme: 'dark' });
    await ctx.addInitScript(t => { const apply = () => Object.entries(t).forEach(([k, v]) => document.documentElement.style.setProperty('--orca-' + k, v)); apply(); document.addEventListener('DOMContentLoaded', apply); }, THEME);
    await ctx.route('**/rpc', async route => { // the DevServer reports a light IDE; the README shows the dark one
      const body = route.request().postData() || '';
      if (!burstSent && /"rmq\.(snapshot|refresh)"/.test(body)) { // snapshots before the SSE burst predate it, so the panel keeps all of it
        const res = await route.fetch(); const text = await res.text();
        return route.fulfill({ response: res, body: text.replace(/"fetchedAt":\d+/g, `"fetchedAt":${Date.now() - 400000}`) });
      }
      if (!body.includes('env.get')) return route.continue();
      const res = await route.fetch();
      await route.fulfill({ response: res, body: (await res.text()).replace('"light"', '"dark"') });
    });
    // Queue sparklines come from snapshots the panel has seen. Feed it a minute of fictional, wavy snapshots
    // in one SSE burst (the last one is the fixture itself), and ask EventSource not to reconnect.
    const first = await firstSnapshot(); let burstSent = false;
    await ctx.route('**/events', async route => { await sleep(3500); burstSent = true; await route.fulfill({ status: 200, headers: { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' }, body: burst(first) }); });
    const page = await ctx.newPage();
    const tab = async (name, wait = 1200) => { await page.getByRole('tab', { name, exact: true }).click(); await sleep(wait); };
    const layout = {};
    // Top/bottom (CSS px, page coordinates) of the smallest elements whose text is exactly each label;
    // the first match is `label`, later ones `label@2`, `label@3`.
    const measure = labels => page.evaluate(labels => Object.fromEntries(labels.flatMap(label => {
      const hits = [...document.querySelectorAll('body *')].filter(el => el.textContent.trim() === label && ![...el.children].some(c => c.textContent.trim() === label) && el.getBoundingClientRect().height > 0);
      return hits.map((el, i) => { const r = el.getBoundingClientRect(); return [i ? `${label}@${i + 1}` : label, [Math.round(r.top + scrollY), Math.round(r.bottom + scrollY)]]; });
    })), labels);
    const full = async (name, labels = []) => {
      await page.mouse.move(0, 0); await page.evaluate(() => { document.activeElement?.blur(); scrollTo(0, 0); });
      // The rail and status bar are pinned to the viewport: grow it to the whole page so a capture paints them in place.
      const viewport = page.viewportSize();
      const height = await page.evaluate(() => document.documentElement.scrollHeight);
      await page.setViewportSize({ width: viewport.width, height });
      const bounds = await page.evaluate(() => {
        const panel = document.querySelector('.d-shell-tabs > .o-tabpanel').getBoundingClientRect();
        const footer = document.querySelector('.d-shell-footer').getBoundingClientRect();
        if (scrollY || document.documentElement.scrollHeight > innerHeight || Math.round(footer.bottom) !== innerHeight) {
          throw new Error('The entire fixture must fit above the pinned status bar');
        }
        return { width: innerWidth, height: innerHeight, rail: document.querySelector('.h-rail').offsetWidth,
          content: Math.min(Math.ceil(panel.bottom) + 14, Math.floor(footer.top)) };
      });
      layout[name] = { ...bounds, ...(await measure(labels)) };
      if (name === 'sqs-redrive') {
        // The label ends inside the button. Include the whole running task and its card border.
        layout[name].redriveBottom = await page.getByRole('button', { name: 'Cancel task', exact: true })
          .evaluate(button => Math.ceil(button.closest('.d-redrive-card').getBoundingClientRect().bottom));
      }
      await page.screenshot({ path: `${SHOTS}/${name}.png` }); console.log('shot', name);
      await page.setViewportSize(viewport);
    };
    const open = async q => { await tab('Queues', 900); await page.getByText(q, { exact: true }).first().click(); await sleep(1600); };
    await page.goto(BASE); await sleep(3000);

    await tab('Overview', 1500); await full('overview', ['Queues by depth', 'Throughput']);
    const viewport = page.viewportSize();
    await page.setViewportSize({ ...viewport, width: 640 }); // Give all four columns of the flow map room.
    await tab('Flow', 4200); await full('flow');
    await page.setViewportSize(viewport);
    await tab('Queues', 1200); await full('queues', ['Queue', '19 of 19 queues']);
    await tab('Exchanges', 1200); await full('exchanges', ['Exchange']);
    await tab('Topology', 1000); await full('topology', ['Routing', 'Dead-letter chains']);
    await page.getByText('Dead letters', { exact: true }).first().click(); await sleep(900); await full('deadletters', ['Dead-letter chains']);
    await open('orders.created'); await full('queue', ['Arguments', 'Bindings', 'Get messages', 'orders.created']);
    await open('jobs');
    const count = page.getByLabel('Messages', { exact: true }).last();
    await count.fill('3'); await count.press('Enter');
    await page.getByText('Base64 payload', { exact: true }).waitFor();
    await full('peek', ['Get messages']);
    await open('jobs.dlq'); await sleep(800);
    await full('dlq', ['Redrive', 'Why they died', 'Latest dead letters', 'jobs.dlq']);
    await tab('Connections'); await full('connections', ['Connection']);
    await tab('Admin'); await full('admin', ['This panel', 'Virtual hosts', 'Users', 'Policies']);
    await serveSqsFixture(ctx);
    await page.reload();
    await tab('Overview');
    await page.getByText('delayed 3', { exact: true }).first().waitFor();
    await full('sqs-overview', ['Throughput', 'Queues by depth']);
    await open('orders-dlq');
    await page.getByText('3 / 12', { exact: false }).first().waitFor();
    await full('sqs-redrive');
    writeFileSync(`${SHOTS}/layout.js`, `window.LAYOUT = ${JSON.stringify(layout, null, 1)};\n`);
  } finally {
    try { await browser?.close(); } finally { stopDevServer(server); }
  }
}

async function render() {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({ viewport: { width: 1600, height: 1000 }, deviceScaleFactor: 1 });
    const errors = [];
    page.on('pageerror', error => errors.push(error));
    mkdirSync('assets/screenshots', { recursive: true });
    for (const file of readdirSync('assets/src').filter(f => f.endsWith('.html')).sort()) {
      const name = file.replace('.html', '');
      const out = name === 'cover' ? 'assets/cover.png' : name === 'icon' ? 'assets/icon.png' : `assets/screenshots/${name}.png`;
      if (name === 'icon') await page.setViewportSize({ width: 256, height: 256 }); else await page.setViewportSize({ width: 1600, height: 1000 });
      await page.goto(`file://${root}assets/src/${file}`); await page.waitForLoadState('networkidle'); await sleep(300);
      if (errors.length) throw errors[0];
      await page.evaluate(() => {
        for (const shot of document.querySelectorAll('.shot')) {
          const rect = shot.getBoundingClientRect();
          if (!rect.height || [...shot.querySelectorAll('img')].some(img => !img.naturalWidth)) {
            throw new Error(`Missing capture: ${shot.dataset.src}`);
          }
          if (!shot.closest('.bleed-b') && rect.bottom > innerHeight) throw new Error(`Clipped capture: ${shot.dataset.src}`);
        }
      });
      await page.screenshot({ path: out, omitBackground: name === 'icon' }); console.log('rendered', out);
    }
  } finally { await browser.close(); }
}

if (process.argv[2] !== 'render') await shoot();
await render();
