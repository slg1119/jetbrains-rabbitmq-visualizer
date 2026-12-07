// README media: captures the panel from the fixture DevServer (fictional data only) with the IDE's
// New UI dark colors, then renders the compositions in assets/src into assets/*.png.
//   node scripts/shoot-media.mjs            # shoot panel captures + render everything
//   node scripts/shoot-media.mjs render     # only re-render assets/src (reuses build/media)
// Needs: ui/node_modules (cd ui && npm ci && npx playwright install chromium) and JDK 21.
import { spawn } from 'node:child_process';
import { mkdirSync, readdirSync, writeFileSync } from 'node:fs';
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
  const child = spawn('./gradlew', ['runDevServer', '--offline', '-q', `--args=--fixtures --port ${PORT}`], { stdio: 'ignore', detached: true });
  for (let i = 0; i < 180; i++) { try { if ((await fetch(BASE)).ok) return child; } catch {} await sleep(1000); }
  throw new Error('DevServer did not start');
}

async function shoot() {
  mkdirSync(SHOTS, { recursive: true });
  const server = await startDevServer();
  const browser = await chromium.launch();
  try {
    const ctx = await browser.newContext({ viewport: { width: 460, height: 1000 }, deviceScaleFactor: 2, colorScheme: 'dark' });
    await ctx.addInitScript(t => { const apply = () => Object.entries(t).forEach(([k, v]) => document.documentElement.style.setProperty('--orca-' + k, v)); apply(); document.addEventListener('DOMContentLoaded', apply); }, THEME);
    await ctx.route('**/rpc', async route => { // the DevServer reports a light IDE; the README shows the dark one
      if (!(route.request().postData() || '').includes('env.get')) return route.continue();
      const res = await route.fetch();
      await route.fulfill({ response: res, body: (await res.text()).replace('"light"', '"dark"') });
    });
    const page = await ctx.newPage();
    const tab = async (name, wait = 1200) => { await page.getByRole('tab', { name, exact: true }).click(); await sleep(wait); };
    const layout = {};
    // Top/bottom (CSS px, page coordinates) of the smallest element whose text is exactly each label.
    const measure = labels => page.evaluate(labels => Object.fromEntries(labels.map(label => {
      const hits = [...document.querySelectorAll('body *')].filter(el => el.textContent.trim() === label && ![...el.children].some(c => c.textContent.trim() === label) && el.getBoundingClientRect().height > 0);
      const r = hits[0]?.getBoundingClientRect();
      return [label, r ? [Math.round(r.top + scrollY), Math.round(r.bottom + scrollY)] : null];
    })), labels);
    const full = async (name, labels = []) => {
      layout[name] = { height: await page.evaluate(() => document.documentElement.scrollHeight), tabs: await page.evaluate(() => Math.round(document.querySelector('[role=tablist]').getBoundingClientRect().bottom + scrollY)), ...(await measure(labels)) };
      await page.screenshot({ path: `${SHOTS}/${name}.png`, fullPage: true }); console.log('shot', name);
    };
    await page.goto(BASE); await sleep(2500);

    await tab('Overview', 1500); await full('overview', ['Watched queues', 'Watch a queue', 'Alerts', 'Trends', 'Nodes', 'Top queues', 'Profiles']);
    await tab('Flow', 4200); await full('flow', ['Profiles']);
    await tab('Topology', 800); await page.getByText('Dead-letter chains').click(); await sleep(600);
    for (let i = 0; i < 12; i++) { // open every chain
      const twisty = page.getByRole('button', { name: 'Expand' }).first();
      if (!(await twisty.count())) break;
      await twisty.click(); await sleep(150);
    }
    await sleep(400); await full('topology', ['Topology view', 'Select a queue or exchange to open its details (Enter opens it directly).', 'Profiles']);
    await tab('Queues', 1000); await full('queues', ['Queues', 'Profiles']);
    await page.getByText('jobs.dlq (DLQ)', { exact: true }).click(); await sleep(1200);
    await page.getByLabel('Messages', { exact: true }).fill('3').catch(() => {});
    await page.getByRole('button', { name: 'Get message(s)' }).click(); await sleep(1500);
    await page.getByText('Redrive messages', { exact: true }).click().catch(() => {}); await sleep(800);
    await full('dlq', ['jobs.dlq', 'Consumers', 'Bindings', 'Live tap', 'Actions', 'Publish message', 'Get messages', 'Message 1', 'Message 2', 'Redrive messages', 'Danger zone']);
    writeFileSync(`${SHOTS}/layout.js`, `window.LAYOUT = ${JSON.stringify(layout, null, 1)};\n`);
  } finally {
    await browser.close();
    try { process.kill(-server.pid); } catch {}
  }
}

async function render() {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({ viewport: { width: 1600, height: 1000 }, deviceScaleFactor: 1 });
    mkdirSync('assets/screenshots', { recursive: true });
    for (const file of readdirSync('assets/src').filter(f => f.endsWith('.html')).sort()) {
      const name = file.replace('.html', '');
      const out = name === 'cover' ? 'assets/cover.png' : name === 'icon' ? 'assets/icon.png' : `assets/screenshots/${name}.png`;
      if (name === 'icon') await page.setViewportSize({ width: 256, height: 256 }); else await page.setViewportSize({ width: 1600, height: 1000 });
      await page.goto(`file://${root}assets/src/${file}`); await page.waitForLoadState('networkidle'); await sleep(300);
      await page.screenshot({ path: out, omitBackground: name === 'icon' }); console.log('rendered', out);
    }
  } finally { await browser.close(); }
}

if (process.argv[2] !== 'render') await shoot();
await render();
