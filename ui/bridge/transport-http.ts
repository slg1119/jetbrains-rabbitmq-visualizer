import type { Call } from './frame-api';
export function httpTransport(receive: (channel: string, payload: any) => void): Call {
  let nextId = 0;
  const events = new EventSource('/events');
  events.onmessage = event => {
    const { channel, payload } = JSON.parse(event.data);
    receive(channel, payload);
  };
  return async (method, params) => {
    const response = await fetch('/rpc', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ id: ++nextId, method, params })
    });
    const result = await response.json();
    if (!result.ok) throw Object.assign(new Error(result.error.message), result.error);
    return result.value;
  };
}
