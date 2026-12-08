// Writes fictional panel storage for README media: an hour of wavy trend history and two watched queues.
// Used by scripts/shoot-media.mjs before it starts the fixture DevServer. Never touches a real broker.
import { mkdirSync, writeFileSync } from 'node:fs';

export function seedStorage(dir = 'build/devserver', now = Date.now()) {
  const wave = (i, base, amp, period, phase = 0) => Math.max(0, Math.round(base + amp * Math.sin(i / period + phase) + amp * 0.12 * Math.sin(i / (period / 2.3) + phase * 2)));
  const total = [];
  for (let i = 0; i <= 720; i++) { // one point per 5 s for the last hour
    const at = now - (720 - i) * 5000;
    const ramp = i / 720;
    const messages = wave(i, 1900 + 960 * ramp, 260, 38);
    const unacked = wave(i, 40, 14, 21, 1);
    total.push([at, messages, messages - unacked, unacked, +(64 + 9 * Math.sin(i / 70) + 4 * Math.sin(i / 23 + 1)).toFixed(2), +(61 + 8 * Math.sin(i / 70 - 0.5) + 3.5 * Math.sin(i / 29 + 2.4)).toFixed(2), 26]);
  }
  const queue = (base, amp, consumers) => {
    const out = [];
    for (let i = 0; i <= 120; i++) { const m = wave(i, base + amp * (i / 120 - 0.5), amp, 14); out.push([now - (120 - i) * 30000, m, m, 0, +(4 + 2 * Math.sin(i / 7)).toFixed(2), +(4 + 2 * Math.sin(i / 8)).toFixed(2), consumers]); }
    return out;
  };
  const storage = {
    watchlist: [
      { vhost: '/', name: 'orders.created', warnAt: 500, dangerAt: 2000 },
      { vhost: '/', name: 'orders.created.dlq', warnAt: 1, dangerAt: 100 },
    ],
    history: { v: 1, total, queues: { '/|orders.created': queue(820, 120, 6), '/|orders.created.dlq': queue(18, 6, 0) } },
  };
  mkdirSync(dir, { recursive: true });
  writeFileSync(`${dir}/storage.json`, JSON.stringify(storage));
}

if (import.meta.url === `file://${process.argv[1]}`) seedStorage();
