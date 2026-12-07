import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG } from './model'
import { applyProfile, isProdLike, maskUrl, newProfileId, parseProfiles, passwordKey, resolveProfile, resolvedId, validateProfile, withProfileStatus, workspaceProfileId, type Profile, type WorkspaceProfile } from './profiles'
import { historyKey } from './history'
import { watchlistKey } from './watch'

const staging: Profile = { id: 'staging', name: 'Staging', url: 'http://staging:15672', username: 'ops', vhost: 'app', readOnly: false }
const detected: WorkspaceProfile = { id: 'ws-localhost-15672-', name: 'Workspace: api', url: 'http://localhost:15672', username: 'guest', vhost: '', readOnly: false, workspaceId: 'w1', workspaceName: 'api', files: ['.env'], source: 'RABBITMQ_URL' }

test('production-looking names and URLs', () => {
  for (const t of ['Prod', 'EU production', 'prd-1', 'Live', 'https://rabbit.prod.example.com', 'http://mq-live:15672']) assert.equal(isProdLike(t), true, t)
  for (const t of ['Product team', 'Local copy', 'http://localhost:15672', 'delivery', 'prods']) assert.equal(isProdLike(t), false, t)
  assert.equal(isProdLike('Staging', 'https://prod-mq:15671'), true)
})

test('resolution: none → Default (settings)', () => {
  const r = resolveProfile({ profiles: [], activeId: null, pinned: false, detected: null })
  assert.equal(r.kind, 'default')
  assert.equal(resolvedId(r), 'default')
  assert.deepEqual(applyProfile(DEFAULT_CONFIG, r), DEFAULT_CONFIG)
  // An active id naming no saved profile also falls back to Default.
  assert.equal(resolveProfile({ profiles: [staging], activeId: 'gone', pinned: false, detected: null }).kind, 'default')
})

test('resolution: the active saved profile overrides url, username and vhost', () => {
  const r = resolveProfile({ profiles: [staging], activeId: 'staging', pinned: false, detected: null })
  assert.equal(r.kind, 'saved')
  const config = applyProfile({ ...DEFAULT_CONFIG, warnAt: 5 }, r)
  assert.deepEqual([config.url, config.username, config.vhost, config.warnAt], ['http://staging:15672', 'ops', 'app', 5])
})

test('resolution: a detected workspace profile wins unless pinned', () => {
  assert.equal(resolveProfile({ profiles: [staging], activeId: 'staging', pinned: false, detected }).kind, 'workspace')
  const pinned = resolveProfile({ profiles: [staging], activeId: 'staging', pinned: true, detected })
  assert.equal(pinned.kind, 'saved')
  assert.equal(resolveProfile({ profiles: [], activeId: 'default', pinned: true, detected }).kind, 'default')
})

test('per-profile keys: Default keeps the original ones', () => {
  assert.equal(passwordKey('default'), 'password')
  assert.equal(passwordKey('staging'), 'password:staging')
  assert.equal(historyKey('default'), 'history')
  assert.equal(historyKey('staging'), 'history:staging')
  assert.equal(watchlistKey('default'), 'watchlist')
  assert.equal(watchlistKey('staging'), 'watchlist:staging')
  assert.equal(workspaceProfileId('http://LocalHost:15672', '/'), 'ws-localhost-15672')
})

test('validateProfile: new prod-like profiles start read-only, explicit choice wins', () => {
  const made = validateProfile({ name: 'EU Prod', url: 'https://mq.example.com:15671/', username: 'ro', vhost: '' }, [])
  assert.ok('profile' in made)
  if ('profile' in made) {
    assert.equal(made.profile.readOnly, true)
    assert.equal(made.profile.id, 'eu-prod')
    assert.equal(made.profile.url, 'https://mq.example.com:15671')
  }
  const unticked = validateProfile({ name: 'EU Prod', url: 'https://mq', username: '', vhost: '', readOnly: false }, [])
  assert.ok('profile' in unticked && unticked.profile.readOnly === false)
  assert.ok('error' in validateProfile({ name: '', url: 'http://x' }, []))
  assert.ok('error' in validateProfile({ name: 'X', url: 'amqp://x' }, []))
  assert.ok('error' in validateProfile({ name: 'X', url: 'http://u:p@x' }, []))
  assert.ok('error' in validateProfile({ name: 'staging', url: 'http://x' }, [staging]))
  assert.ok('error' in validateProfile({ id: 'nope', name: 'Y', url: 'http://x' }, [staging]))
  const edited = validateProfile({ id: 'staging', name: 'Staging', url: 'http://s2', username: 'ops', vhost: '' }, [staging])
  assert.ok('profile' in edited && edited.profile.id === 'staging')
})

test('ids and stored values', () => {
  assert.equal(newProfileId('Local copy', []), 'local-copy')
  assert.equal(newProfileId('Local copy', ['local-copy']), 'local-copy-2')
  assert.equal(newProfileId('Default', []), 'profile-default')
  assert.equal(newProfileId('ws-thing', []), 'profile-ws-thing')
  assert.equal(newProfileId('운영', []).startsWith('profile'), true)
  assert.deepEqual(parseProfiles([staging, { ...staging }, { id: 'default', name: 'x', url: 'http://x' }, { id: 'ws-a', name: 'x', url: 'http://x' }, 'junk', { id: 'ok', name: ' Ok ', url: 'http://ok', tone: 'nope' }]),
    [staging, { id: 'ok', name: 'Ok', url: 'http://ok', username: '', vhost: '', readOnly: false }])
})

test('status bar: [name] prefix and profile tooltip, unchanged for Default', () => {
  const base = { text: '20 msgs', icon: 'layers' as const, tone: 'success' as const, tooltip: 'RabbitMQ' }
  assert.deepEqual(withProfileStatus(base, { kind: 'default', profile: null }, 'http://localhost:15672'), base)
  const s = withProfileStatus(base, { kind: 'saved', profile: staging }, 'http://staging:15672')
  assert.equal(s.text, '[Staging] 20 msgs')
  assert.equal(s.tone, 'success')
  assert.equal(s.icon, 'layers')
  assert.equal(s.tooltip.startsWith('Profile Staging · http://staging:15672\n'), true)
  assert.equal(maskUrl('http://u:secret@h:1/x'), 'http://h:1/x')
})
