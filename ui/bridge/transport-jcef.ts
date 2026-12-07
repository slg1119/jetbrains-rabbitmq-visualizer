import type { Call, Listener } from './frame-api';
export function jcefTransport(receive: (channel: string, payload: any) => void): Call {
  let nextId = 0;
  const pending = new Map<number, { resolve: Listener; reject: Listener }>();
  const w = window as any;
  w.__rmqReply = (id: number, ok: boolean, value: any) => {
    const request = pending.get(id);
    pending.delete(id);
    if (ok) request?.resolve(value);
    else request?.reject(Object.assign(new Error(value.message), value));
  };
  w.__rmqEvent = receive;
  return (method, params) => new Promise((resolve, reject) => {
    const id = ++nextId;
    pending.set(id, { resolve, reject });
    try { w.__rmqSend(JSON.stringify({ id, method, params })); }
    catch (e) { pending.delete(id); reject(e); }
  });
}
