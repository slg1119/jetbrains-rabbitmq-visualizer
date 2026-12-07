export type Call = (method: string, params: object | null) => Promise<any>;
export type Listener = (payload: any) => void;
export function createFrameApi(call: Call, onNavigationReady?: () => void) {
  const listeners = new Map<string, Set<Listener>>();
  function subscribe(channel: string, listener: Listener) {
    const group = listeners.get(channel) ?? new Set<Listener>();
    listeners.set(channel, group);
    group.add(listener);
    return { dispose() { group.delete(listener); } };
  }
  function receive(channel: string, payload: any) {
    if (channel === 'theme') document.documentElement.classList.toggle('light', payload.colorScheme === 'light');
    for (const listener of listeners.get(channel) ?? []) listener(payload);
  }
  const store = (name: string) => ({
    get: (key?: string) => call(name + '.get', { key }),
    set: (key: string, value: unknown) => call(name + '.set', { key, value }),
    delete: (key: string) => call(name + '.delete', { key }),
    keys: () => call(name + '.keys', {}),
    onDidChange: (listener: Listener) => subscribe(name, listener)
  });
  const api = {
    api: { major: 1, minor: 0 }, locale: navigator.language,
    plugin: {
      request(name: string, input: unknown = null, options?: { timeoutMs?: number; signal?: AbortSignal }) {
        return new Promise((resolve, reject) => {
          const signal = options?.signal;
          let timer: ReturnType<typeof setTimeout> | undefined;
          const cleanup = () => { clearTimeout(timer); signal?.removeEventListener('abort', abort); };
          const abort = () => { cleanup(); reject(new DOMException('Aborted', 'AbortError')); };
          if (signal?.aborted) { abort(); return; }
          signal?.addEventListener('abort', abort, { once: true });
          if (options?.timeoutMs !== undefined) timer = setTimeout(() => {
            cleanup();
            reject(Object.assign(new Error('Request timed out'), { code: 'timeout' }));
          }, options.timeoutMs);
          call('plugin.request', { name, input }).then(v => { cleanup(); resolve(v); }, e => { cleanup(); reject(e); });
        });
      },
      on: (event: string, handler: Listener) => {
        const subscription = subscribe('plugin', p => { if (p.event === event) handler(p.payload); });
        if (event === 'rmq.navigate') onNavigationReady?.();
        return subscription;
      }
    },
    storage: store('storage'), settings: store('settings'),
    secrets: {
      get: (_key: string) => Promise.resolve(null),
      set: (key: string, value: string) => call('secrets.set', { key, value }),
      delete: (key: string) => call('secrets.delete', { key })
    },
    files: {
      saveAs(options: { suggestedName?: string; mimeType?: string; data: string | ArrayBuffer }) {
        const { data, ...rest } = options;
        if (typeof data === 'string') return call('files.saveAs', { ...rest, data });
        const bytes = new Uint8Array(data);
        let binary = '';
        for (const byte of bytes) binary += String.fromCharCode(byte);
        return call('files.saveAs', { ...rest, dataBase64: btoa(binary) });
      }
    },
    shell: { openExternal: (url: string) => call('shell.openExternal', { url }) },
    on: subscribe,
    host: {
      has: () => false,
      call: () => Promise.reject(Object.assign(new Error('Host call unavailable'), { code: 'not_permitted' }))
    }
  };
  return { api, receive };
}
