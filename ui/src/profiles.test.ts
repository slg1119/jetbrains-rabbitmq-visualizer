import { assert, test } from 'orca/testing'
import { DEFAULT_CONFIG } from './model'
import { applyProfile, awsSecretKey, effectivePollSeconds, estimateSqsRequestsPerDay, isProdLike, maskUrl, newProfileId, parseProfiles, passwordKey, profileKind, resolveProfile, resolvedId, snapshotProfile, validateProfile, withProfileStatus, workspaceProfileId, type Profile, type WorkspaceProfile } from './profiles'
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

const sqsProfile = { name: 'Development SQS', kind: 'sqs', sqs: { region: 'us-east-1', auth: 'keys', accessKeyId: 'EXAMPLE000000000' } }

test('SQS profiles derive the display URL and preserve validated fields on storage round trip', () => {
  const made = validateProfile({ ...sqsProfile, username: 'ignored', vhost: 'ignored' }, [])
  if ('error' in made) throw new Error(made.error)
  assert.equal(made.profile.url, 'https://sqs.us-east-1.amazonaws.com')
  assert.deepEqual([made.profile.username, made.profile.vhost], ['', ''])
  assert.deepEqual(made.profile.sqs, { ...sqsProfile.sqs, cloudwatchRates: false })
  assert.equal(profileKind(made.profile), 'sqs')
  assert.deepEqual(parseProfiles([made.profile]), [made.profile])
  assert.equal(profileKind(parseProfiles([staging])[0]), 'rabbitmq')
  assert.equal(profileKind(null), 'rabbitmq')
  assert.equal(awsSecretKey(made.profile.id), 'aws:development-sqs')

  const endpoint = 'http://localhost:29324'
  const custom = validateProfile({ ...sqsProfile, sqs: { region: 'us-east-1', auth: 'profile', awsProfile: 'sandbox', endpoint, queuePrefix: 'x'.repeat(80), cloudwatchRates: true } }, [])
  if ('error' in custom) throw new Error(custom.error)
  assert.equal(custom.profile.url, endpoint)
  assert.deepEqual(custom.profile.sqs, { region: 'us-east-1', auth: 'profile', awsProfile: 'sandbox', endpoint, queuePrefix: 'x'.repeat(80), cloudwatchRates: true })
})

test('SQS profile validation rejects malformed broker fields', () => {
  assert.ok('error' in validateProfile({ ...sqsProfile, kind: 'unknown' }, []))
  assert.ok('error' in validateProfile({ ...sqsProfile, sqs: undefined }, []))
  for (const fields of [
    { region: '' }, { region: 'US-East-1' }, { region: 'us-east-10' }, { region: 'useast1' },
    { auth: 'other' }, { accessKeyId: undefined }, { accessKeyId: 'a'.repeat(16) }, { accessKeyId: 'A'.repeat(15) }, { accessKeyId: 'A'.repeat(129) },
    { auth: 'profile' }, { auth: 'profile', awsProfile: '' }, { auth: 'profile', awsProfile: 'two words' },
    { endpoint: 'ftp://example.test' }, { endpoint: 'http://' }, { endpoint: 'https://user:password@example.test' },
    { queuePrefix: 'x'.repeat(81) }, { queuePrefix: 5 }, { cloudwatchRates: 'yes' }
  ]) {
    assert.ok('error' in validateProfile({ ...sqsProfile, sqs: { ...sqsProfile.sqs, ...fields } }, []), JSON.stringify(fields))
  }
})

test('SQS profiles recognize production names and summarize the host without credentials', () => {
  const base = { text: '20 msgs', icon: 'layers' as const, tone: 'success' as const, tooltip: 'Queues' }
  const check = (input: Parameters<typeof validateProfile>[0], host: string) => {
    const made = validateProfile(input, [])
    if ('error' in made) throw new Error(made.error)
    assert.equal(made.profile.readOnly, true)
    const resolved = { kind: 'saved' as const, profile: made.profile }
    assert.equal(snapshotProfile(resolved, DEFAULT_CONFIG, true, false, null).url, host)
    assert.equal(withProfileStatus(base, resolved, made.profile.url).tooltip.startsWith(`Profile ${made.profile.name} · ${host}\n`), true)
  }
  check({ ...sqsProfile, name: 'EU prod' }, 'sqs · us-east-1')
  check({ ...sqsProfile, sqs: { region: 'us-east-1', auth: 'profile', awsProfile: 'orders-production' } }, 'sqs · us-east-1')
  check({ ...sqsProfile, sqs: { ...sqsProfile.sqs, endpoint: 'http://sqs-live.example.test:29324' } }, 'sqs-live.example.test:29324')
})

test('SQS request estimate counts queue attributes and ListQueues pages per poll', () => {
  assert.equal(estimateSqsRequestsPerDay(100, 30), 290880)
  assert.equal(estimateSqsRequestsPerDay(1001, 30), 1003 * 2880)
})

test('SQS polls every 30 s unless the shared interval was changed', () => {
  assert.equal(effectivePollSeconds('sqs', DEFAULT_CONFIG.pollSeconds), 30)
  assert.equal(effectivePollSeconds('sqs', 60), 60)
  assert.equal(effectivePollSeconds('rabbitmq', DEFAULT_CONFIG.pollSeconds), DEFAULT_CONFIG.pollSeconds)
  assert.equal(effectivePollSeconds('sqs', 900), 300)
})
