import { createFrameApi } from './frame-api';
import { jcefTransport } from './transport-jcef';
import { httpTransport } from './transport-http';
import { installSelectPopup } from './select-popup';
const inJcef = typeof (window as any).__rmqSend === 'function';
// JCEF's off-screen rendering never paints the native <select> popup; draw our own there.
if (inJcef) installSelectPopup();
const transport = inJcef ? jcefTransport : httpTransport;
const call = transport((channel, payload) => frame.receive(channel, payload));
const frame = createFrameApi(call, inJcef ? () => { void call('ide.ready', {}).catch(console.error); } : undefined);
(window as any).orca = frame.api;
const env = await call('env.get', {});
frame.api.locale = env.locale;
document.documentElement.classList.toggle('light', env.colorScheme === 'light');
await import('../src/frame/main.ts');
