import type { OrcaWorkerApi } from 'orca/worker'
import { createHash } from 'node:crypto'
import { DEFAULT_CONFIG, emptySnapshot, errorSnapshot, summarize, statusBarState, type Config, type SnapshotProfile } from './model'
import { connectionRow, channelRow, exchangeRow, vhostRow, exchangeDetail, type QueueDetail } from './console-model'
import { listConnections, listChannels, listExchanges, listVhosts, getExchange, listExchangeBindings, closeConnection, declareExchange, deleteExchange, bind, unbind, ApiError } from './client'
import { RABBIT_CAPABILITIES, SQS_CAPABILITIES, requireCapability, unsupported, type BrokerProvider } from './broker/provider'
import { createProvider, createSqsProfileProvider } from './broker/factory'
import { nodeAwsEnv } from './sqs/aws-env'
import { SqsError } from './sqs/client'
import { CredentialError } from './sqs/credentials'
import type { SqsProvider } from './sqs/provider'
import { EXCHANGE_TYPES, exchangeNameProblem, type BindingTarget, clamp, utf8Bytes, MAX_PAYLOAD_BYTES, MAX_PEEK, MAX_REPEAT, PROPERTY_KEYS, type HeaderValue, type PeekMessage } from './actions'
import { registerMessageTools, peekAnswer } from './handlers/index'
import { applyWatchlist, parseWatchlist, watchlistKey } from './watch'
import { decodeStore, emptyStore, encodeStore, record as recordHistory, withTrends, historyKey } from './history'
import { decide, initialNotifyState } from './notify'
import { startMcpServer } from './mcp/server'
import { defaultTapEngine } from './tap'
import { createProfiles } from './handlers/profiles'
import { applyProfile, effectivePollSeconds, profileKind, resolvedId, snapshotProfile, withProfileStatus, PROFILE_STORAGE_KEYS, DEFAULT_PROFILE_ID, type Resolved } from './profiles'

let stop = () => {}

export default function activate(orca: OrcaWorkerApi, makeProvider = createProvider, makeAwsEnv = nodeAwsEnv): void {
  let config = { ...DEFAULT_CONFIG }
  let snapshot = emptySnapshot(config.url)
  let lastSent = ''
  let active = true
  let timer: ReturnType<typeof setTimeout> | undefined
  let flight: Promise<typeof snapshot> | undefined
  let rerun = false
  // Watchlist, trend history and notifications (see src/watch.ts, src/history.ts, src/notify.ts).
  let store = emptyStore()
  let storeLoaded = false
  let lastSaved = 0
  let notifyState = initialNotifyState()
  let watchTimer: ReturnType<typeof setTimeout> | undefined
  // Broker profiles (src/handlers/profiles.ts): history and watchlist keys follow the profile in use.
  const profiles = createProfiles(orca)
  let profileId = DEFAULT_PROFILE_ID
  let resolved: Resolved = { kind: 'default', profile: null }
  let profileInfo: SnapshotProfile | undefined

  const cachedSqs = new Map<string, { settingsHash: string; provider: BrokerProvider }>()
  const mfa = new Map<string, { requestId: string; result: Promise<string>; finish: (code: string | null) => void }>()

  function askMfa(serial: string, profile: string): Promise<string> {
    const pending = mfa.get(profile)
    if (pending) return pending.result

    const requestId = globalThis.crypto.randomUUID()
    let finish!: (code: string | null) => void
    const result = new Promise<string>((resolve, reject) => {
      const timeout = setTimeout(() => finish(null), 120_000)
      finish = code => {
        clearTimeout(timeout)
        mfa.delete(profile)
        if (code === null) reject(new CredentialError('mfa_required', profile, 'Could not obtain AWS MFA code'))
        else resolve(code)
      }
    })
    mfa.set(profile, { requestId, result, finish })
    try { orca.panels.post('rmq.mfaRequired', { requestId, profile, serial }) }
    catch { finish(null) }
    return result
  }
  orca.panels.handle('rmq.mfaCode', input => {
    if (typeof input?.requestId !== 'string' || (input.code !== null && (typeof input.code !== 'string' || !/^[0-9]{6}$/.test(input.code)))) {
      throw failure('invalid_params', 'Give an MFA request ID and a six-digit code, or cancel with null.')
    }
    for (const pending of mfa.values()) {
      if (pending.requestId === input.requestId) {
        pending.finish(input.code)
        break
      }
    }
    return ok
  })
  const deps = { awsEnv: makeAwsEnv({ askMfa }) }
  profiles.setSqsTester(async (profile, aws) => {
    try {
      const provider = createSqsProfileProvider(profile, aws, deps)
      return { ok: true, queues: await provider.testConnection() }
    } catch (error) {
      return { ok: false, error: error instanceof CredentialError || error instanceof SqsError ? error.message : 'SQS connection test failed.' }
    }
  })

  /** Settings with the active profile (saved, or detected from the workspace .env) on top. */
  async function loadProfileConnection() {
    const settings = await orca.settings.get()
    const base = { ...DEFAULT_CONFIG }
    for (const key of Object.keys(base) as (keyof Config)[]) {
      const value = settings[key]
      if (typeof value !== typeof base[key]) continue
      if (key === 'metric' && !['messages', 'ready', 'unacked'].includes(String(value))) continue
      if (typeof value === 'number' && (!Number.isInteger(value) || (key !== 'pollSeconds' && value < 0))) continue
      Object.assign(base, { [key]: value })
    }
    const active = await profiles.active()
    const profile = active.resolved.profile
    const isSqs = profileKind(profile) === 'sqs'
    base.pollSeconds = effectivePollSeconds(isSqs ? 'sqs' : 'rabbitmq', base.pollSeconds)
    const config = applyProfile(base, active.resolved)
    const password = isSqs ? '' : await profiles.password(active.resolved) ?? (config.username === 'guest' ? 'guest' : '')
    const readOnly = profile ? profile.readOnly : settings.readOnly === true
    const secrets = { password, aws: isSqs ? await profiles.awsSecret(active.resolved) : null }
    return {
      config, password, readOnly, active,
      // Profile settings remain accessible even when the provider cannot be built (e.g. missing keys).
      get provider() {
        if (profile?.kind !== 'sqs') return makeProvider(profile, config, secrets, deps)
        const settingsHash = createHash('sha256').update(JSON.stringify([profile, config, secrets.aws])).digest('hex')
        const cached = cachedSqs.get(profile.id)
        if (cached?.settingsHash === settingsHash) return cached.provider
        cachedSqs.delete(profile.id)
        const provider = makeProvider(profile, config, secrets, deps)
        cachedSqs.set(profile.id, { settingsHash, provider })
        return provider
      },
    }
  }
  /** Connection for the MCP server and the panel handlers. */
  async function loadConnection() {
    const { config, password, readOnly, provider } = await loadProfileConnection()
    return { config, password, readOnly, provider }
  }
  /** A different profile: keep the old one's history, then start the new one's from its own key. */
  function switchProfile(id: string) {
    if (storeLoaded && store.total.length && lastSaved < (store.total.at(-1)?.at ?? 0)) saveHistory()
    profileId = id
    void defaultTapEngine.stopAll() // live taps belong to the old broker
    store = emptyStore(); storeLoaded = false; lastSaved = 0
    snapshot = emptySnapshot(config.url)
    notifyState = initialNotifyState()
  }

  async function run() {
    let broker = snapshot.broker ?? 'rabbitmq'
    let capabilities = snapshot.capabilities ?? RABBIT_CAPABILITIES
    try {
      const connection = await loadProfileConnection()
      const { readOnly, active } = connection
      config = connection.config
      resolved = active.resolved
      broker = profileKind(resolved.profile)
      capabilities = broker === 'sqs' ? SQS_CAPABILITIES : RABBIT_CAPABILITIES
      if (resolvedId(resolved) !== profileId) switchProfile(resolvedId(resolved))
      profileInfo = snapshotProfile(resolved, config, readOnly, active.pinned, active.detected)
      const { provider } = connection
      broker = provider.kind
      capabilities = provider.capabilities
      const watchlist = parseWatchlist(await orca.storage.get(watchlistKey(profileId)).catch(() => null))
      if (!storeLoaded) {
        storeLoaded = true
        store = decodeStore(await orca.storage.get(historyKey(profileId)).catch(() => null), Date.now())
      }
      const raw = await provider.fetchRaw()
      const queueConfig = broker === 'sqs' ? { ...config, dlqPattern: '' } : config
      snapshot = applyWatchlist(summarize(raw, queueConfig, snapshot.history, Date.now()), raw.queues, queueConfig, watchlist)
      store = recordHistory(store, snapshot)
      snapshot = withTrends(snapshot, store, config.metric)
    } catch (error) {
      snapshot = errorSnapshot(snapshot, config.url, error instanceof Error ? error.message : String(error), Date.now())
    }
    snapshot = { ...snapshot, broker, capabilities, ...(profileInfo ? { profile: profileInfo } : {}) }
    if (!active) return snapshot
    const state = withProfileStatus(statusBarState(snapshot), resolved, config.url)
    const serialized = JSON.stringify(state)
    if (serialized !== lastSent) {
      try {
        await orca.host.call('statusBar.update', { id: 'rabbitmq', ...state })
        lastSent = serialized
      } catch (error) { orca.log('Status bar update failed: ' + String(error)) }
    }
    try { orca.panels.post('rmq.updated', snapshot) }
    catch (error) { orca.log('Panel update failed: ' + String(error)) }
    const decision = decide(notifyState, snapshot, Date.now(), config)
    notifyState = decision.state
    for (const { title, body } of decision.notifications) {
      try { await orca.host.call('notifications.show', { title, body }) }
      catch (error) { orca.log('Notification failed: ' + String(error)) }
    }
    if (snapshot.status === 'ok' && Date.now() - lastSaved >= 60_000) saveHistory()
    return snapshot
  }
  function saveHistory() {
    lastSaved = Date.now()
    orca.storage.set(historyKey(profileId), encodeStore(store)).catch(error => orca.log('History save failed: ' + String(error)))
  }

  function poll(): Promise<typeof snapshot> {
    if (flight) return flight
    clearTimeout(timer)
    flight = run().finally(() => {
      flight = undefined
      if (!active) return
      if (rerun) { rerun = false; void poll() }
      else timer = setTimeout(() => { void poll() }, config.pollSeconds * 1000)
    })
    return flight
  }
  const subscription = orca.settings.onDidChange(() => {
    if (flight) rerun = true
    else void poll()
  })
  // The panel edits the watchlist; poll shortly after typing stops (the worker's own history writes are ignored).
  const storageSubscription = orca.storage.onDidChange(({ key }) => {
    if (key !== watchlistKey(profileId) && !PROFILE_STORAGE_KEYS.includes(key)) return
    clearTimeout(watchTimer)
    watchTimer = setTimeout(pollSoon, 400)
  })
  orca.panels.handle('rmq.watchlist', async input => {
    const key = watchlistKey(resolvedId((await profiles.active()).resolved))
    if (input?.entries === undefined) return { entries: parseWatchlist(await orca.storage.get(key)) }
    if (!Array.isArray(input.entries)) throw failure('invalid_params', 'entries must be an array of { vhost, name, warnAt?, dangerAt? }.')
    const entries = parseWatchlist(input.entries)
    await orca.storage.set(key, entries)
    return { entries }
  })
  orca.panels.handle('rmq.list', async ({kind}) => {
    const {config, password, provider} = await loadConnection()
    switch (kind) {
      case 'connections':
        requireCapability(provider, 'connections', 'Connections')
        return {kind, rows: (await listConnections(config,password)).map(connectionRow)}
      case 'channels':
        requireCapability(provider, 'connections', 'Connections')
        return {kind, rows: (await listChannels(config,password)).map(channelRow)}
      case 'exchanges':
        requireCapability(provider, 'exchanges', 'Exchanges')
        return {kind, rows: (await listExchanges(config,password)).map(exchangeRow)}
      case 'vhosts':
        requireCapability(provider, 'topology', 'Topology')
        return {kind, rows: (await listVhosts(config,password)).map(vhostRow)}
    }
  })
  orca.panels.handle('rmq.queue', async ({vhost,name}) => {
    const {provider} = await loadConnection()
    return await provider.queueDetail(vhost, name) as QueueDetail
  })
  orca.panels.handle('rmq.exchange', async ({vhost,name}) => {
    const {config,password,provider} = await loadConnection()
    requireCapability(provider, 'exchanges', 'Exchanges')
    const [row,bindings] = await Promise.all([getExchange(config,password,vhost,name),listExchangeBindings(config,password,vhost,name)])
    return exchangeDetail(row,bindings)
  })
  /** Polls soon so the status bar and open panels see a change. */
  function pollSoon() {
    if (!active) return
    if (flight) rerun = true
    else void poll()
  }
  /** Runs one management action: refused in read-only mode, API errors mapped to host codes, then a poll. */
  async function mutate<T>(action: string, run: (config: Config, password: string, provider: BrokerProvider) => Promise<T>,
    connection?: Awaited<ReturnType<typeof loadConnection>>): Promise<T> {
    const { config, password, readOnly, provider } = connection ?? await loadConnection()
    if (readOnly) throw failure('not_permitted', `${action} is disabled: the RabbitMQ Visualizer readOnly setting is on.`)
    try { return await run(config, password, provider) }
    catch (error) { throw mapError(action, error) }
    finally { pollSoon() }
  }
  orca.panels.handle('rmq.publish', input => {
    const vhost = text(input?.vhost, 'vhost', true)
    const exchange = text(input?.exchange ?? '', 'exchange', true)
    const routingKey = text(input?.routingKey ?? '', 'routingKey', true)
    const payload = text(input?.payload ?? '', 'payload', true)
    if (!exchange && !routingKey) throw failure('invalid_params', 'Give a routing key (the queue name) for the default exchange.')
    if (utf8Bytes(payload) > MAX_PAYLOAD_BYTES) throw failure('invalid_params', `Payload is over ${MAX_PAYLOAD_BYTES / 1024} KiB.`)
    const payloadEncoding = input.payloadEncoding ?? 'string'
    if (payloadEncoding !== 'string' && payloadEncoding !== 'base64') throw failure('invalid_params', 'payloadEncoding must be string or base64.')
    const headers = record(input.headers, 'headers', v => ['string', 'number', 'boolean'].includes(typeof v)) as Record<string, HeaderValue> | undefined
    const properties = record(input.properties, 'properties', v => typeof v === 'string' || typeof v === 'number') as Record<string, string | number> | undefined
    for (const key of Object.keys(properties ?? {})) {
      if (!(PROPERTY_KEYS as readonly string[]).includes(key) || key === 'content_type') throw failure('invalid_params', `Unknown property "${key}"; use contentType for content_type.`)
    }
    const repeat = clamp(input.repeat, 1, MAX_REPEAT, 1)
    const contentType = input.contentType === undefined ? undefined : text(input.contentType, 'contentType', true)
    const persistent = input.persistent !== false
    return mutate(repeat === 1 ? 'Publish' : `Publish ${repeat} messages`, async (_config, _password, provider) => {
      let sent = 0, routed = 0
      for (let i = 0; i < repeat; i++) {
        try {
          const answer = await provider.publish({ vhost, exchange, routingKey, payload, payloadEncoding, contentType, headers,
            persistent, properties, sqs: input.sqs })
          sent++
          if (answer.routed) routed++
        } catch (error) {
          if (sent === 0) throw error
          const mapped = mapError('Publish', error)
          throw failure(mapped.code, `Sent ${sent} of ${repeat} messages, then: ${mapped.message}`)
        }
      }
      return { sent, routed, unrouted: sent - routed }
    })
  })
  orca.panels.handle('rmq.peek', input => {
    const vhost = text(input?.vhost, 'vhost', true)
    const queue = text(input?.queue, 'queue')
    const count = clamp(input.count, 1, MAX_PEEK, 1)
    const requeue = input.requeue !== false
    return mutate(requeue ? 'Get messages' : 'Get messages (ack, remove)', async (_config, _password, provider) => {
      // Payloads are trimmed to keep the answer under Orca's 1 MiB cap (src/handlers/index.ts).
      return peekAnswer(await provider.getMessages(vhost, queue, count, requeue, { force: input.force === true }), requeue)
    })
  })
  orca.panels.handle('rmq.peekGuard', async input => {
    text(input?.vhost, 'vhost', true)
    const queue = text(input?.queue, 'queue')
    const { provider } = await loadConnection()
    try { return await requireSqs(provider, 'Peek guard').peekGuard(queue) }
    catch (error) { throw mapError('Peek guard', error) }
  })
  orca.panels.handle('rmq.moveTasks', async input => {
    const queue = text(input?.queue, 'queue')
    const { provider } = await loadConnection()
    try { return { tasks: await requireSqs(provider, 'Message move tasks').listMoveTasks(queue) } }
    catch (error) { throw mapError('List message move tasks', error) }
  })
  orca.panels.handle('rmq.moveTask.start', input => {
    const source = text(input?.source, 'source')
    const destination = input.destination === undefined ? undefined : text(input.destination, 'destination', true) || undefined
    return mutate('Start message move task', (_config, _password, provider) =>
      requireSqs(provider, 'Message move tasks').startMoveTask({ source, destination, maxPerSecond: input.maxPerSecond }))
  })
  orca.panels.handle('rmq.moveTask.cancel', input => {
    const taskHandle = text(input?.taskHandle, 'taskHandle')
    return mutate('Cancel message move task', (_config, _password, provider) =>
      requireSqs(provider, 'Message move tasks').cancelMoveTask(taskHandle))
  })
  orca.panels.handle('rmq.purge', input => {
    const vhost = text(input?.vhost, 'vhost', true), queue = text(input?.queue, 'queue')
    return mutate(`Purge of "${queue}"`, async (_config, _password, provider) => {
      await provider.purgeQueue(vhost, queue)
      return provider.kind === 'sqs' ? { ...ok, cooldownMs: (provider as SqsProvider).purgeCooldownMs(queue) } : ok
    })
  })
  orca.panels.handle('rmq.deleteQueue', input => {
    const vhost = text(input?.vhost, 'vhost', true), queue = text(input?.queue, 'queue')
    const opts = { ifEmpty: input.ifEmpty === true, ifUnused: input.ifUnused === true }
    return mutate(`Delete of "${queue}"`, async (_config, _password, provider) => { await provider.deleteQueue(vhost, queue, opts); return ok })
  })
  orca.panels.handle('rmq.declareQueue', input => {
    const vhost = text(input?.vhost, 'vhost', true), name = text(input?.name, 'name')
    const args = record(input.arguments, 'arguments', v => ['string', 'number', 'boolean'].includes(typeof v))
    return mutate(`Declare of "${name}"`, async (_config, _password, provider) => {
      await provider.declareQueue(vhost, name, { durable: input.durable !== false, auto_delete: input.autoDelete === true, arguments: args ?? {} })
      return ok
    })
  })
  orca.panels.handle('rmq.closeConnection', input => {
    const name = text(input?.name, 'name')
    return mutate('Close connection', async (config, password, provider) => {
      requireCapability(provider, 'connections', 'Connections')
      await closeConnection(config, password, name)
      return ok
    })
  })
  const exchangeTarget = (input: { vhost: string; name: string }) => {
    const vhost = text(input?.vhost, 'vhost'), name = text(input?.name, 'name')
    const problem = exchangeNameProblem(name)
    if (problem) throw failure('invalid_params', problem)
    return { vhost, name }
  }
  const bindingTarget = (input: BindingTarget): BindingTarget => {
    const vhost = text(input?.vhost, 'vhost'), source = text(input?.source, 'source'), destination = text(input?.destination, 'destination')
    if (source === 'amq.default') throw failure('invalid_params', 'Source must not be the default exchange.')
    if (input.destinationType !== 'queue' && input.destinationType !== 'exchange') throw failure('invalid_params', 'destinationType must be queue or exchange.')
    return { vhost, source, destination, destinationType: input.destinationType }
  }
  orca.panels.handle('rmq.declareExchange', input => {
    const target = exchangeTarget(input)
    if (!EXCHANGE_TYPES.includes(input.type)) throw failure('invalid_params', 'Type must be direct, fanout, topic or headers.')
    return mutate('Declare exchange', async (c, p, provider) => {
      requireCapability(provider, 'exchanges', 'Exchanges')
      await declareExchange(c, p, { ...target, type: input.type, durable: input.durable !== false, autoDelete: input.autoDelete === true, internal: input.internal === true })
      return ok
    })
  })
  orca.panels.handle('rmq.deleteExchange', input => {
    const target = exchangeTarget(input)
    return mutate('Delete exchange', async (c, p, provider) => {
      requireCapability(provider, 'exchanges', 'Exchanges')
      await deleteExchange(c, p, { ...target, ifUnused: input.ifUnused === true })
      return ok
    })
  })
  orca.panels.handle('rmq.bind', input => {
    const target = bindingTarget(input), routingKey = text(input.routingKey, 'routingKey', true)
    const args = record(input.arguments, 'arguments', v => ['string', 'number', 'boolean'].includes(typeof v)) as Record<string, HeaderValue> | undefined
    return mutate('Bind', async (c, p, provider) => {
      requireCapability(provider, 'topology', 'Topology')
      await bind(c, p, { ...target, routingKey, arguments: args })
      return ok
    })
  })
  orca.panels.handle('rmq.unbind', input => {
    const target = bindingTarget(input), propertiesKey = text(input.propertiesKey, 'propertiesKey')
    return mutate('Unbind', async (c, p, provider) => {
      requireCapability(provider, 'topology', 'Topology')
      await unbind(c, p, { ...target, propertiesKey })
      return ok
    })
  })
  registerMessageTools(orca, { connection: loadConnection, mutate })
  const mcp = startMcpServer(orca, { connection: loadConnection, mutate, snapshot: poll })
  orca.panels.handle('rmq.mcpStatus', async () => ({ ...mcp.status(), allowWrites: (await orca.settings.get()).mcpAllowWrites !== false }))
  // Activating a profile polls at once; one already in flight is followed by a fresh one, which is awaited.
  profiles.register({ connection: loadProfileConnection, poll: async () => { if (flight) { rerun = true; await flight.catch(() => {}) } return flight ?? poll() } })
  orca.panels.handle('rmq.snapshot', () => snapshot.status === 'idle' ? poll() : snapshot)
  orca.panels.handle('rmq.refresh', poll)
  orca.commands.register('rabbitmq.refresh', async () => withProfileStatus(statusBarState(await poll()), resolved, config.url).text)
  stop = () => {
    void mcp.stop(); void defaultTapEngine.stopAll()
    active = false
    for (const prompt of mfa.values()) prompt.finish(null)
    cachedSqs.clear()
    clearTimeout(timer); clearTimeout(watchTimer); subscription.dispose(); storageSubscription.dispose(); profiles.dispose()
    if (store.total.length && lastSaved < (store.total.at(-1)?.at ?? 0)) saveHistory()
  }
  void poll()
}

export function deactivate() { stop() }

function requireSqs(provider: BrokerProvider, feature: string): SqsProvider {
  if (provider.kind !== 'sqs') throw unsupported(provider.kind, feature)
  return provider as SqsProvider
}

type Code = 'invalid_params' | 'not_permitted' | 'action_failed'
const ok = { ok: true as const }

function failure(code: Code, message: string): Error & { code: Code } {
  return Object.assign(new Error(message), { code })
}

/** ApiError → host error code: 400/404 invalid_params, 401/403 not_permitted, anything else action_failed. */
function mapError(action: string, error: unknown): Error & { code: Code } {
  if (error instanceof CredentialError) return failure('action_failed', error.message)
  if (error instanceof ApiError) {
    const s = error.status
    const code: Code = s === 400 || s === 404 ? 'invalid_params' : s === 401 || s === 403 ? 'not_permitted' : 'action_failed'
    const hint = s === 404 ? 'not found (it may have been deleted, or the vhost is wrong)' :
      s === 403 ? 'permission denied for this user' : s === 401 ? 'authentication failed' :
      s === 400 ? 'rejected by RabbitMQ' : s === null ? 'RabbitMQ is unreachable' : 'RabbitMQ returned an error'
    return failure(code, `${action} failed: ${hint}. ${error.message}`)
  }
  const code = (error as { code?: unknown } | null)?.code
  if (code === 'invalid_params' || code === 'not_permitted' || code === 'action_failed') return error as Error & { code: Code }
  return failure('action_failed', `${action} failed: ${error instanceof Error ? error.message : String(error)}`)
}

function text(value: unknown, field: string, allowEmpty = false): string {
  if (typeof value !== 'string' || (!allowEmpty && !value.trim())) throw failure('invalid_params', `${field} must be a${allowEmpty ? '' : ' non-empty'} string.`)
  return value
}

function record(value: unknown, field: string, valid: (v: unknown) => boolean): Record<string, unknown> | undefined {
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'object' || Array.isArray(value)) throw failure('invalid_params', `${field} must be an object.`)
  for (const [key, v] of Object.entries(value)) {
    if (!valid(v)) throw failure('invalid_params', `${field}.${key} has an unsupported value.`)
  }
  return value as Record<string, unknown>
}
