import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright';

const base = process.env.RMQ_DEV_URL || 'http://127.0.0.1:47700/';
const fixture = JSON.parse(await readFile(new URL('../../src/dev/resources/devfixtures/core.json', import.meta.url)));
const queues = fixture['GET /api/queues*'].body;
const total = queues.reduce((sum, q) => sum + q.messages, 0);
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({ viewport: { width: 1300, height: 900 } });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', message => { if (message.type() === 'error') errors.push(message.text()); });
  await page.goto(base);
  async function openTab(name) {
    await page.getByRole('tab', { name, exact: true }).click();
    const panel = page.getByRole('tabpanel', { name, exact: true });
    await panel.waitFor();
    return panel;
  }

  const queue = queues[0].name;
  const tabs = {
    Overview: panel => panel.getByText(/^messages waiting/), // may add ", up N" from stored history
    Flow: panel => panel.getByRole('img', { name: /^Live message flow:/ }),
    Queues: panel => panel.getByRole('button', { name: 'Actions for ' + queue, exact: true }),
    Exchanges: panel => panel.getByRole('button', { name: 'orders', exact: true }),
    Topology: panel => panel.getByText('11 exchanges · 19 queues', { exact: true }),
    Connections: panel => panel.getByRole('button', { name: 'sample-worker', exact: true }),
    Channels: panel => panel.getByText('sample channel', { exact: true }),
    Admin: panel => panel.getByRole('button', { name: 'Sort Vhosts', exact: true }),
    Cluster: panel => panel.getByText('Cluster nodes', { exact: true }),
  };
  for (const [name, ready] of Object.entries(tabs)) {
    const panel = await openTab(name);
    const content = ready(panel);
    await content.waitFor();
    if (name === 'Overview') {
      const headline = (await content.locator('..').innerText()).replace(/\s+/g, ' ');
      assert.ok(headline.startsWith(total.toLocaleString('en-US') + ' messages waiting'), 'Overview matches fixture total: ' + headline);
    }
    if (name === 'Admin') {
      const policies = panel.locator('.d-admin-section-policies');
      await policies.getByText('orders-ttl', { exact: true }).waitFor();
      await policies.getByRole('button', { name: 'Add policy', exact: true }).waitFor();
    }
    if (name === 'Cluster') {
      await panel.getByText('Shovels & federation', { exact: true }).waitFor();
      const shovel = panel.locator('.h-link').filter({ hasText: 'orders-to-archive' });
      await shovel.getByText('running', { exact: true }).waitFor();
    }
    if (name === 'Flow') {
      const canvas = panel.locator('canvas');
      await canvas.waitFor();
      for (let frame = 0; frame < 2; frame++) {
        const before = await canvas.evaluate(element => element.toDataURL());
        await page.waitForFunction(previous => {
          const current = document.querySelector('[role="tabpanel"] canvas');
          return current && current.toDataURL() !== previous;
        }, before, { polling: 100, timeout: 5000 });
      }
    }
    assert.equal(await page.getByText('Connection failed', { exact: true }).count(), 0, name + ' has no connection error');
    console.log('Rendered', name);
  }

  const queueList = await openTab('Queues');
  const queueActions = tabs.Queues(queueList);
  await queueActions.click();
  const stop = queueList.getByRole('button', { name: 'Stop watching', exact: true });
  if (await stop.count()) {
    await stop.click();
    await queueActions.click();
  }
  await queueList.getByRole('button', { name: 'Watch queue', exact: true }).click();
  async function openWatchThresholds() {
    const overview = await openTab('Overview');
    await overview.getByText('Watched', { exact: true }).waitFor();
    await overview.getByRole('button', { name: 'Actions for ' + queue, exact: true }).click();
    await overview.getByRole('button', { name: 'Edit thresholds', exact: true }).click();
    return overview.getByLabel('Warn at', { exact: true });
  }
  const warn = await openWatchThresholds();
  const [savedWatch] = await Promise.all([
    page.waitForResponse(response => {
      const request = response.request();
      if (new URL(response.url()).pathname !== '/rpc' || request.method() !== 'POST') return false;
      const { method, params } = request.postDataJSON();
      return method === 'storage.set' && params.key === 'watchlist' &&
        params.value.some(entry => entry.name === queue && entry.warnAt === 17);
    }),
    warn.fill('17'),
  ]);
  assert.equal((await savedWatch.json()).ok, true, 'Saved the warning threshold');
  await page.reload();
  const persistedWarn = await openWatchThresholds();
  assert.equal(await persistedWarn.inputValue(), '17', 'Warning threshold survives reload');

  const activeProfile = page.getByTitle('Broker profile', { exact: true });
  await activeProfile.click();
  await page.getByRole('button', { name: 'Manage profiles', exact: true }).click();
  const profileId = Date.now();
  const addProfile = page.getByRole('button', { name: 'Add profile', exact: true });
  const saveProfile = page.getByRole('button', { name: 'Save profile', exact: true });
  const nameInput = page.getByLabel('Name', { exact: true });
  const rabbitProfile = 'Smoke RabbitMQ ' + profileId;
  await addProfile.click();
  await nameInput.fill(rabbitProfile);
  await page.getByLabel('Management URL').fill('http://rabbitmq.example.invalid:15672');
  await saveProfile.click();
  await page.getByText(rabbitProfile, { exact: true }).waitFor();

  const sqsProfile = 'Smoke SQS ' + profileId;
  await addProfile.click();
  await page.getByRole('button', { name: 'Amazon SQS', exact: true }).click();
  await page.getByRole('button', { name: 'Access keys', exact: true }).click();
  await nameInput.fill(sqsProfile);
  await page.getByLabel('Region', { exact: true }).fill('us-east-1');
  const accessKey = page.getByLabel('Access key ID', { exact: true });
  await accessKey.fill('AKIDEXAMPLE');
  const secret = page.getByLabel('Secret access key', { exact: true });
  assert.equal(await secret.getAttribute('type'), 'password', 'SQS secret is a password field');
  await secret.fill('fictional-smoke-test-secret');
  await page.getByLabel('Endpoint (optional)', { exact: true }).fill('http://sqs.example.invalid:9324');
  await saveProfile.click();
  await page.getByText('The access key ID needs 16–128 uppercase letters or digits.', { exact: true }).waitFor();
  await accessKey.fill('AKIDEXAMPLE00000');
  await saveProfile.click();
  await page.getByText(sqsProfile, { exact: true }).waitFor();
  assert.equal(await activeProfile.isVisible(), true, 'The profile menu is visible after saving');
  assert.equal((await activeProfile.innerText()).trim(), 'Default', 'Saving profiles keeps the fixture broker active');
  assert.equal(await page.getByText('Connection failed', { exact: true }).count(), 0);
  assert.deepEqual(errors, []);
  console.log('Fixture smoke passed');
} finally {
  await browser.close();
}
