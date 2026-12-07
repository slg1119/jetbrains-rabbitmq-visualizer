import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright';

const base = process.env.RMQ_DEV_URL || 'http://127.0.0.1:47706/';
const fixture = JSON.parse(await readFile(new URL('../../src/dev/resources/devfixtures/core.json', import.meta.url)));
const queues = fixture['GET /api/queues*'].body;
const total = queues.reduce((sum, q) => sum + q.messages, 0);
const compact = n => n < 1000 ? String(n) : n < 1e6 ? (Math.round(n / 100) / 10) + 'k' : (Math.round(n / 1e5) / 10) + 'm';
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({ viewport: { width: 1300, height: 900 } });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', message => { if (message.type() === 'error') errors.push(message.text()); });
  await page.goto(base);
  await page.getByRole('tab', { name: 'Overview', exact: true }).click();
  await page.getByRole('heading', { name: 'Watched queues' }).waitFor();
  const messages = page.getByText('Messages', { exact: true }).first();
  await messages.waitFor();
  assert.ok((await messages.locator('..').innerText()).includes(compact(total)), 'Overview matches fixture total');
  for (const name of ['Overview', 'Flow', 'Connections', 'Channels', 'Exchanges', 'Queues', 'Topology', 'Admin']) {
    await page.getByRole('tab', { name, exact: true }).click();
    await page.getByRole('tabpanel').first().waitFor();
    if (name === 'Flow') {
      const canvas = page.locator('canvas');
      await canvas.waitFor();
      await page.waitForTimeout(2500);
      const first = await canvas.evaluate(el => el.toDataURL());
      await page.waitForTimeout(350);
      assert.notEqual(await canvas.evaluate(el => el.toDataURL()), first, 'Flow animates');
    }
    assert.ok(!(await page.getByRole('tabpanel').first().innerText()).includes('Connection failed'), name);
    console.log('Rendered', name);
  }
  await page.getByRole('tab', { name: 'Overview', exact: true }).click();
  const queue = queues[0].name;
  const stop = page.getByRole('button', { name: 'Stop watching ' + queue });
  if (await stop.count()) await stop.click();
  await page.getByLabel('Watch a queue').selectOption({ label: queue });
  await page.getByRole('button', { name: 'Watch', exact: true }).click();
  await stop.waitFor();
  await page.locator('summary').filter({ hasText: 'Thresholds' }).first().click();
  const warn = page.getByLabel('Warn at').first();
  await warn.fill('17');
  await warn.blur();
  await page.getByText('vhost / · warn 17', { exact: true }).waitFor();
  await page.reload();
  await page.getByRole('tab', { name: 'Overview', exact: true }).click();
  await page.locator('summary').filter({ hasText: 'Thresholds' }).first().click();
  await page.getByLabel('Warn at').first().waitFor();
  assert.equal(await page.getByLabel('Warn at').first().inputValue(), '17');
  await page.locator('summary').filter({ hasText: 'Profiles' }).click();
  await page.getByRole('button', { name: 'Add profile' }).click();
  const profile = 'Smoke ' + Date.now();
  await page.getByLabel('Name', { exact: true }).fill(profile);
  await page.getByLabel('Management URL').fill('http://rabbitmq.example.invalid:15672');
  await page.getByRole('button', { name: 'Save profile' }).click();
  await page.getByRole('option', { name: profile, exact: true }).waitFor({ state: 'attached' });
  assert.deepEqual(errors, []);
  console.log('Fixture smoke passed');
} finally {
  await browser.close();
}
