// Broker profiles in the panel: the header's profile menu, pin toggle and "Detected from .env" badge,
// and the "Profiles" section (list, add/edit/delete, test connection). Saved profiles are read from
// plugin storage; every change goes through the worker (rmq.profiles.*), which keeps passwords in
// secrets and the detected workspace password in its memory. The panel never shows a password.
import { atom, read, set, update, plugin, settings, storage, Stack, Row, Text, Badge, Button, Input, Checkbox, KeyValue, Switch } from 'orca'
import '../protocol-profiles'
import { DEFAULT_CONFIG, type Snapshot } from '../model'
import { ACTIVE_PROFILE_KEY, DEFAULT_PROFILE_ID, DEFAULT_PROFILE_NAME, PROFILES_KEY, effectivePollSeconds, estimateSqsRequestsPerDay, isProdLike, maskUrl, parseProfiles, profileKind, sqsProfileHost, type BrokerKind, type Profile } from '../profiles'
import type { ProfilesState, SaveProfileInput, TestProfileInput, TestProfileResult } from '../protocol-profiles'
import type { SqsProfileFields } from '../protocol-sqs'
import { KitBox, MenuButton, Button as KitButton } from './kit'
import { run, StatusLine, TwoStep, isBusy, statuses } from './common'

type Draft = {
  id?: string; name: string; kind: BrokerKind; url: string; username: string; vhost: string; password: string; readOnly: boolean | null
  sqs: SqsProfileFields; secretAccessKey: string; sessionToken: string; hasAwsSecret?: boolean
}
const blank: Draft = {
  name: '', kind: 'rabbitmq', url: 'http://localhost:15672', username: 'guest', vhost: '', password: '', readOnly: null,
  sqs: { region: 'us-east-1', auth: 'keys' }, secretAccessKey: '', sessionToken: ''
}

/** Saved profiles as storage holds them; null until loaded. */
const saved = atom<Profile[] | null>('savedProfiles', null)
const storedActive = atom<string>('storedActiveProfile', DEFAULT_PROFILE_ID)
const draft = atom<Draft | null>('profileDraft', null)
const tests = atom<Record<string, TestProfileResult>>('profileTests', {})
const pollSeconds = atom('profilePollSeconds', DEFAULT_CONFIG.pollSeconds)

async function load() {
  const [list, active] = await Promise.all([storage.get(PROFILES_KEY), storage.get(ACTIVE_PROFILE_KEY)])
  set(saved, parseProfiles(list))
  set(storedActive, typeof active === 'string' ? active : DEFAULT_PROFILE_ID)
}

/** Shows what a rmq.profiles.* answer says at once, without waiting for the storage change event. */
function apply(state: ProfilesState) {
  set(saved, state.profiles.map(({ hasPassword: _, hasAwsSecret: _aws, ...p }) => p))
  set(storedActive, state.activeId)
}

/** Loads the saved profiles and follows changes; call from the panel's setup. */
export function setupProfiles() {
  void load().catch(() => set(saved, read(saved) ?? []))
  const storageChanges = storage.onDidChange(({ key }) => {
    if (key === PROFILES_KEY || key === ACTIVE_PROFILE_KEY) void load().catch(() => {})
  })
  const loadInterval = async () => {
    const { pollSeconds: value } = await settings.get()
    set(pollSeconds, typeof value === 'number' && Number.isInteger(value) ? Math.max(2, Math.min(300, value)) : DEFAULT_CONFIG.pollSeconds)
  }
  const refreshInterval = () => { void loadInterval().catch(() => {}) }
  refreshInterval()
  const settingsChanges = settings.onDidChange(refreshInterval)
  return { dispose: () => { storageChanges.dispose(); settingsChanges.dispose() } }
}

const draftProdLike = (d: Draft) => d.kind === 'sqs'
  ? isProdLike(d.name, d.sqs.auth === 'profile' ? d.sqs.awsProfile : undefined, d.sqs.endpoint)
  : isProdLike(d.name, d.url)

// ---------------------------------------------------------------------------
// Header

function activateProfile(id: string, onChanged: () => void, pinned?: boolean) {
  return run('profile:activate', () => plugin.request('rmq.profiles.activate', pinned === undefined ? { id } : { id, pinned }), r => { apply(r); return {} }).then(onChanged)
}
export function pinProfile(pinned: boolean, onChanged: () => void) {
  return activateProfile(read(storedActive), onChanged, pinned)
}

/** Profile switcher pill; pin is now in the shell menu. */
export function ProfileHeader({ snapshot: s, onChanged, onManage }: { snapshot: Snapshot; onChanged: () => void; onManage?: () => void }) {
  const list = read(saved) ?? []
  const p = s.profile
  const detected = p?.detected ?? null
  const value = p?.id ?? read(storedActive)
  const options = [
    { value: DEFAULT_PROFILE_ID, label: `${DEFAULT_PROFILE_NAME} (settings)` },
    ...list.map(x => ({ value: x.id, label: x.readOnly ? `${x.name} (read-only)` : x.name })),
    ...(detected ? [{ value: detected.id, label: `${detected.name} (.env)` }] : [])
  ]
  if (!options.some(o => o.value === value)) options.push({ value, label: p?.name ?? value })
  const name = p?.name ?? list.find(x => x.id === value)?.name ?? DEFAULT_PROFILE_NAME
  return <KitBox className="d-profile-pill d-menu-pill">
    <MenuButton id="broker-profile" label={name} accessibleLabel="Broker profile" disabled={isBusy('profile:activate')}
      items={[...options.map(o => ({ label: o.label, checked: o.value === value, onPress: () => activateProfile(o.value, onChanged) })), ...(onManage ? [{label:'Manage profiles',onPress:onManage}] : [])]}/>
  </KitBox>
}

export function ProfileNotice({ snapshot: s }: { snapshot: Snapshot }) {
  const list = read(saved) ?? []
  const p = s.profile
  const detected = p?.detected ?? null
  if (!detected && !read(statuses)['profile:activate']?.text && !read(statuses)['profile:saveDetected']?.text) return null
  const alreadySaved = detected && list.some(x => x.url === detected.url && x.username === detected.username && x.vhost === detected.vhost)
  return <Stack gap="xs">
    {detected ? <Row wrap gap="xs" align="center">
      <Badge tone="accent">Detected from .env</Badge>
      <Text muted size="xs">{detected.name} · {detected.url} · {detected.source} in {detected.files.join(', ')}{p?.kind !== 'workspace' ? ' (not in use: a profile is pinned)' : ''}</Text>
      {alreadySaved ? null : <Button size="sm" variant="outline" icon="add" disabled={isBusy('profile:saveDetected')}
        onPress={() => run('profile:saveDetected', () => plugin.request('rmq.profiles.saveDetected', {}), r => { apply(r); return { tone: 'success', text: `Saved as "${r.profiles.find(x => x.id === r.id)?.name ?? r.id}".` } })}>Save as profile</Button>}
    </Row> : null}
    <StatusLine id="profile:activate"/>
    <StatusLine id="profile:saveDetected"/>
  </Stack>
}

// ---------------------------------------------------------------------------
// Profiles section

function TestLine({ id }: { id: string }) {
  const t = read(tests)[id]
  if (!t) return <StatusLine id={`profile:test:${id}`}/>
  if (t.ok && 'queues' in t) return <Text tone="success" size="xs">Connected to Amazon SQS · {t.queues} {t.queues === 1 ? 'queue' : 'queues'}</Text>
  return t.ok
    ? <Text tone="success" size="xs">Connected to {t.cluster ?? 'RabbitMQ'}{t.version ? ` (${t.version})` : ''} at {t.url}</Text>
    : <Text tone="danger" size="xs">{t.error}</Text>
}

function editProfile(profile: Profile) {
  const { id, name, url, username, vhost, readOnly } = profile
  const kind = profileKind(profile)
  const rabbit = kind === 'rabbitmq' ? { url, username, vhost } : {}
  set(draft, { ...blank, ...rabbit, id, name, kind, readOnly, sqs: profile.sqs ?? blank.sqs })
  if (profile.sqs?.auth === 'keys') {
    void plugin.request('rmq.profiles.list').then(state => {
      const hasAwsSecret = state.profiles.find(p => p.id === id)?.hasAwsSecret
      update(draft, cur => cur?.id === id ? { ...cur, hasAwsSecret } : cur)
    }).catch(() => {})
  }
}

function testConnection(id: string, input: TestProfileInput) {
  update(tests, all => { const next = { ...all }; delete next[id]; return next })
  void run(`profile:test:${id}`, () => plugin.request('rmq.testProfile', input), result => { update(tests, all => ({ ...all, [id]: result })); return {} })
}

function ProfileRow({ profile, active, onChanged }: { profile: Profile; active: boolean; onChanged: () => void }) {
  return <KitBox className="h-profile-row" gap="xs">
    <KitBox gap="none">
      <Row justify="between" gap="xs">
        <Text weight="medium" truncate>{profile.name}</Text>
        <Row gap="xs">
          {active ? <Badge tone="success">Active</Badge> : null}
          {profile.readOnly ? <Badge tone="warning">Read-only</Badge> : null}
        </Row>
      </Row>
      <Text muted size="xs">{profile.sqs ? sqsProfileHost(profile.sqs) : `${maskUrl(profile.url)} · ${profile.username || '(no user)'}${profile.vhost ? ` · vhost ${profile.vhost}` : ''}`}</Text>
    </KitBox>
    <Row wrap gap="sm">
      <Button size="sm" variant="outline" icon="edit" onPress={() => editProfile(profile)}>Edit</Button>
      <Button size="sm" variant="outline" disabled={isBusy(`profile:test:${profile.id}`)} onPress={() => testConnection(profile.id, { id: profile.id })}>Test connection</Button>
      <TwoStep id={`profile:delete:${profile.id}`} label="Delete" confirm={`Delete ${profile.name}`} icon="delete" busy={isBusy(`profile:delete:${profile.id}`)}
        onConfirm={() => { void run(`profile:delete:${profile.id}`, () => plugin.request('rmq.profiles.delete', { id: profile.id }), r => { apply(r); return {} }).then(onChanged) }}/>
    </Row>
    <TestLine id={profile.id}/>
    <StatusLine id={`profile:delete:${profile.id}`}/>
  </KitBox>
}

function SqsFields({ d, edit, queueCount }: { d: Draft; edit: (patch: Partial<Draft>) => void; queueCount: number }) {
  const sqs = d.sqs
  const editSqs = (patch: Partial<SqsProfileFields>) => edit({ sqs: { ...sqs, ...patch } })
  const requests = estimateSqsRequestsPerDay(queueCount, effectivePollSeconds('sqs', read(pollSeconds)))
  return <>
    <Input label="Region" value={sqs.region} placeholder="us-east-1" onChange={region => editSqs({ region })}/>
    <KitBox className="d-peek-segment f1-profile-segment" direction="row" gap="none">
      <KitButton variant={sqs.auth === 'keys' ? 'primary' : 'secondary'} onPress={() => editSqs({ auth: 'keys' })}>Access keys</KitButton>
      <KitButton variant={sqs.auth === 'profile' ? 'primary' : 'secondary'} onPress={() => editSqs({ auth: 'profile' })}>AWS profile</KitButton>
    </KitBox>
    {sqs.auth === 'keys' ? <>
      <Input label="Access key ID" value={sqs.accessKeyId ?? ''} onChange={accessKeyId => editSqs({ accessKeyId })}/>
      <Input label="Secret access key" type="password" value={d.secretAccessKey} placeholder={d.hasAwsSecret ? 'unchanged' : ''} onChange={secretAccessKey => edit({ secretAccessKey })}/>
      <Input label="Session token" type="password" value={d.sessionToken} placeholder="Optional" onChange={sessionToken => edit({ sessionToken })}/>
    </> : <Input label="AWS profile name" value={sqs.awsProfile ?? ''} onChange={awsProfile => editSqs({ awsProfile })}/>}
    <Input label="Endpoint (optional)" value={sqs.endpoint ?? ''} placeholder="LocalStack or ElasticMQ" onChange={endpoint => editSqs({ endpoint })}/>
    <Input label="Queue name prefix" value={sqs.queuePrefix ?? ''} maxLength={80} onChange={queuePrefix => editSqs({ queuePrefix })}/>
    <Stack gap="xs">
      <Switch label="CloudWatch rates" checked={sqs.cloudwatchRates ?? false} onChange={cloudwatchRates => editSqs({ cloudwatchRates })}/>
      <Text muted size="xs">About $0.17 per queue per month.</Text>
    </Stack>
    <Text muted size="xs">≈ {requests.toLocaleString()} requests/day at the current interval</Text>
  </>
}

function ProfileForm({ d, onChanged, queueCount }: { d: Draft; onChanged: () => void; queueCount: number }) {
  const edit = (patch: Partial<Draft>) => update(draft, cur => cur ? { ...cur, ...patch } : cur)
  const prodLike = draftProdLike(d)
  const readOnly = d.readOnly ?? (d.id === undefined && prodLike)
  const testId = d.id ?? 'new'
  const { endpoint, ...sqs } = d.sqs
  const target = {
    ...(d.id ? { id: d.id } : {}),
    ...(d.kind === 'sqs' ? {
      kind: 'sqs' as const,
      sqs: { ...sqs, ...(endpoint?.trim() ? { endpoint: endpoint.trim() } : {}) },
      ...(sqs.auth === 'keys' && d.secretAccessKey ? { secretAccessKey: d.secretAccessKey } : {}),
      ...(sqs.auth === 'keys' && d.sessionToken ? { sessionToken: d.sessionToken } : {})
    } : { url: d.url, username: d.username, vhost: d.vhost, ...(d.password ? { password: d.password } : {}) })
  }
  const testInput: TestProfileInput = 'kind' in target ? { ...target, name: d.name } : target
  const input: SaveProfileInput = { ...target, name: d.name, readOnly, ...(d.kind === 'rabbitmq' && !d.id && !d.password ? { password: '' } : {}) }
  const save = () => run('profile:save', () => plugin.request('rmq.profiles.save', input),
    r => { apply(r); return { tone: 'success', text: `Saved "${r.profiles.find(x => x.id === r.id)?.name ?? r.id}".` } }).then(ok => { if (ok) { set(draft, null); onChanged() } })
  const tested = read(tests)[testId]
  return <KitBox className="f1-form f1-panel" gap="md">
    <Text weight="medium">{d.id ? `Edit ${d.name || 'profile'}` : 'New profile'}</Text>
    <KitBox className="d-peek-segment f1-profile-segment" direction="row" gap="none">
      <KitButton variant={d.kind === 'rabbitmq' ? 'primary' : 'secondary'} onPress={() => edit({ kind: 'rabbitmq' })}>RabbitMQ</KitButton>
      <KitButton variant={d.kind === 'sqs' ? 'primary' : 'secondary'} onPress={() => edit({ kind: 'sqs' })}>Amazon SQS</KitButton>
    </KitBox>
    <Input label="Name" value={d.name} maxLength={60} placeholder="Staging" onChange={v => edit({ name: v })}/>
    {d.kind === 'sqs' ? <SqsFields d={d} edit={edit} queueCount={tested?.ok && 'queues' in tested ? tested.queues : queueCount}/> : <>
      <Input label="Management URL" value={d.url} placeholder="http://localhost:15672" onChange={v => edit({ url: v })}/>
      <KitBox className="f1-form-pair" direction="row" gap="md">
        <Input label="Username" value={d.username} onChange={v => edit({ username: v })}/>
        <Input label="Virtual host" value={d.vhost} placeholder="All" onChange={v => edit({ vhost: v })}/>
      </KitBox>
      <Input label="Profile password" type="password" value={d.password} placeholder={d.id ? 'Unchanged' : ''} onChange={v => edit({ password: v })}/>
    </>}
    <Checkbox label="Read-only" description="Hide and refuse publish, get, purge, delete and close." checked={readOnly} onChange={v => edit({ readOnly: v })}/>
    {prodLike && !readOnly ? <Text tone="warning" size="xs">This looks like a production broker ({d.kind === 'sqs' ? 'name, AWS profile or endpoint' : 'name or URL'} says prod/production/prd/live). Read-only is recommended.</Text> : null}
    <Row wrap gap="sm">
      <KitButton variant="primary" icon="check" disabled={isBusy('profile:save')} onPress={() => { void save() }}>Save profile</KitButton>
      <Button variant="outline" disabled={isBusy(`profile:test:${testId}`)} onPress={() => testConnection(testId, testInput)}>Test connection</Button>
      <Button variant="ghost" onPress={() => set(draft, null)}>Cancel</Button>
    </Row>
    <TestLine id={testId}/>
    <StatusLine id="profile:save"/>
  </KitBox>
}

/** The "Profiles" section: saved profiles, the editor and connection tests. */
export function ProfilesSection({ snapshot: s, onChanged }: { snapshot: Snapshot; onChanged: () => void }) {
  const list = read(saved)
  const d = read(draft)
  const activeId = s.profile?.id ?? read(storedActive)
  return <Stack gap="sm"><Text weight="semibold">Profiles</Text>
    <Stack gap="sm">
      <KeyValue items={[{ label: DEFAULT_PROFILE_NAME, value: 'Settings → Plugins → Queue Visualizer, and Connection settings in the header menu' }]}/>
      {list === null ? <Text muted size="xs">Loading…</Text> : list.length === 0 ? <Text muted size="xs">No saved profiles: the settings are the only broker.</Text>
        : list.map(p => <ProfileRow profile={p} active={p.id === activeId} onChanged={onChanged}/>)}
      {d ? <ProfileForm d={d} onChanged={onChanged} queueCount={s.queueCount}/> : <Row><Button icon="add" variant="outline" onPress={() => set(draft, { ...blank })}>Add profile</Button></Row>}
    </Stack>
  </Stack>
}
