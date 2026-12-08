// Broker profiles in the panel: the header's profile menu, pin toggle and "Detected from .env" badge,
// and the "Profiles" section (list, add/edit/delete, test connection). Saved profiles are read from
// plugin storage; every change goes through the worker (rmq.profiles.*), which keeps passwords in
// secrets and the detected workspace password in its memory. The panel never shows a password.
import { atom, read, set, update, plugin, storage, Stack, Row, Box, Text, Badge, Button, Input, Checkbox, KeyValue } from 'orca'
import '../protocol-profiles'
import type { Snapshot } from '../model'
import { ACTIVE_PROFILE_KEY, DEFAULT_PROFILE_ID, DEFAULT_PROFILE_NAME, PROFILES_KEY, isProdLike, maskUrl, parseProfiles, type Profile } from '../profiles'
import type { ProfilesState, TestProfileInput, TestProfileResult } from '../protocol-profiles'
import { KitBox, MenuButton, Button as KitButton } from './kit'
import { run, StatusLine, TwoStep, isBusy, statuses } from './common'

type Draft = { id?: string; name: string; url: string; username: string; vhost: string; password: string; readOnly: boolean | null }
const blank: Draft = { name: '', url: 'http://localhost:15672', username: 'guest', vhost: '', password: '', readOnly: null }

/** Saved profiles as storage holds them; null until loaded. */
const saved = atom<Profile[] | null>('savedProfiles', null)
const storedActive = atom<string>('storedActiveProfile', DEFAULT_PROFILE_ID)
const draft = atom<Draft | null>('profileDraft', null)
const tests = atom<Record<string, TestProfileResult>>('profileTests', {})

async function load() {
  const [list, active] = await Promise.all([storage.get(PROFILES_KEY), storage.get(ACTIVE_PROFILE_KEY)])
  set(saved, parseProfiles(list))
  set(storedActive, typeof active === 'string' ? active : DEFAULT_PROFILE_ID)
}

/** Shows what a rmq.profiles.* answer says at once, without waiting for the storage change event. */
function apply(state: ProfilesState) {
  set(saved, state.profiles.map(({ hasPassword: _, ...p }) => p))
  set(storedActive, state.activeId)
}

/** Loads the saved profiles and follows changes; call from the panel's setup. */
export function setupProfiles() {
  void load().catch(() => set(saved, read(saved) ?? []))
  return storage.onDidChange(({ key }) => {
    if (key === PROFILES_KEY || key === ACTIVE_PROFILE_KEY) void load().catch(() => {})
  })
}

/** Whether the draft will be saved read-only: what the user chose, else on for production-looking new profiles. */
const draftReadOnly = (d: Draft) => d.readOnly ?? (d.id === undefined && isProdLike(d.name, d.url))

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
  return t.ok
    ? <Text tone="success" size="xs">Connected to {t.cluster ?? 'RabbitMQ'}{t.version ? ` (${t.version})` : ''} at {t.url}</Text>
    : <Text tone="danger" size="xs">{t.error}</Text>
}

function testConnection(id: string, input: TestProfileInput) {
  update(tests, all => { const next = { ...all }; delete next[id]; return next })
  void run(`profile:test:${id}`, () => plugin.request('rmq.testProfile', input), result => { update(tests, all => ({ ...all, [id]: result })); return {} })
}

function ProfileRow({ profile, active, onChanged }: { profile: Profile; active: boolean; onChanged: () => void }) {
  return <Box border radius="sm" padding="sm" gap="xs">
    <Row justify="between" gap="xs">
      <Text weight="medium" truncate>{profile.name}</Text>
      <Row gap="xs">
        {active ? <Badge tone="success">Active</Badge> : null}
        {profile.readOnly ? <Badge tone="warning">Read-only</Badge> : null}
      </Row>
    </Row>
    <Text muted size="xs">{maskUrl(profile.url)} · {profile.username || '(no user)'}{profile.vhost ? ` · vhost ${profile.vhost}` : ''}</Text>
    <Row wrap gap="sm">
      <Button size="sm" variant="outline" icon="edit" onPress={() => set(draft, { id: profile.id, name: profile.name, url: profile.url, username: profile.username, vhost: profile.vhost, password: '', readOnly: profile.readOnly })}>Edit</Button>
      <Button size="sm" variant="outline" disabled={isBusy(`profile:test:${profile.id}`)} onPress={() => testConnection(profile.id, { id: profile.id })}>Test connection</Button>
      <TwoStep id={`profile:delete:${profile.id}`} label="Delete" confirm={`Delete ${profile.name}`} icon="delete" busy={isBusy(`profile:delete:${profile.id}`)}
        onConfirm={() => { void run(`profile:delete:${profile.id}`, () => plugin.request('rmq.profiles.delete', { id: profile.id }), r => { apply(r); return {} }).then(onChanged) }}/>
    </Row>
    <TestLine id={profile.id}/>
    <StatusLine id={`profile:delete:${profile.id}`}/>
  </Box>
}

function ProfileForm({ d, onChanged }: { d: Draft; onChanged: () => void }) {
  const edit = (patch: Partial<Draft>) => update(draft, cur => cur ? { ...cur, ...patch } : cur)
  const readOnly = draftReadOnly(d)
  const prodLike = isProdLike(d.name, d.url)
  const testId = d.id ?? 'new'
  const save = () => run('profile:save', () => plugin.request('rmq.profiles.save', {
    ...(d.id ? { id: d.id } : {}),
    name: d.name, url: d.url, username: d.username, vhost: d.vhost, readOnly,
    // Editing with the field left empty keeps the stored password; a new profile stores what was typed.
    ...(d.password || !d.id ? { password: d.password } : {})
  }), r => { apply(r); return { tone: 'success', text: `Saved "${r.profiles.find(x => x.id === r.id)?.name ?? r.id}".` } }).then(ok => { if (ok) { set(draft, null); onChanged() } })
  return <KitBox className="f1-form f1-panel" gap="md">
    <Text weight="medium">{d.id ? `Edit ${d.name || 'profile'}` : 'New profile'}</Text>
    <Input label="Name" value={d.name} maxLength={60} placeholder="Staging" onChange={v => edit({ name: v })}/>
    <Input label="Management URL" value={d.url} placeholder="http://localhost:15672" onChange={v => edit({ url: v })}/>
    <KitBox className="f1-form-pair" direction="row" gap="md">
      <Input label="Username" value={d.username} onChange={v => edit({ username: v })}/>
      <Input label="Virtual host" value={d.vhost} placeholder="All" onChange={v => edit({ vhost: v })}/>
    </KitBox>
    <Input label="Profile password" type="password" value={d.password} placeholder={d.id ? 'Unchanged' : ''} onChange={v => edit({ password: v })}/>
    <Checkbox label="Read-only" description="Hide and refuse publish, get, purge, delete and close." checked={readOnly} onChange={v => edit({ readOnly: v })}/>
    {prodLike && !readOnly ? <Text tone="warning" size="xs">This looks like a production broker (name or URL says prod/production/prd/live). Read-only is recommended.</Text> : null}
    <Row wrap gap="sm">
      <KitButton variant="primary" icon="check" disabled={isBusy('profile:save')} onPress={() => { void save() }}>Save profile</KitButton>
      <Button variant="outline" disabled={isBusy(`profile:test:${testId}`)} onPress={() => testConnection(testId, { ...(d.id ? { id: d.id } : {}), url: d.url, username: d.username, vhost: d.vhost, ...(d.password ? { password: d.password } : {}) })}>Test connection</Button>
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
      <KeyValue items={[{ label: DEFAULT_PROFILE_NAME, value: 'Settings → Plugins → RabbitMQ Visualizer, and Connection settings in the header menu' }]}/>
      {list === null ? <Text muted size="xs">Loading…</Text> : list.length === 0 ? <Text muted size="xs">No saved profiles: the settings are the only broker.</Text>
        : list.map(p => <ProfileRow profile={p} active={p.id === activeId} onChanged={onChanged}/>)}
      {d ? <ProfileForm d={d} onChanged={onChanged}/> : <Row><Button icon="add" variant="outline" onPress={() => set(draft, { ...blank })}>Add profile</Button></Row>}
    </Stack>
  </Stack>
}
