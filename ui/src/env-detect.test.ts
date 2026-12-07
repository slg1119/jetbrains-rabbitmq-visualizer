import { assert, test } from 'orca/testing'
import { detectBroker, isLocalWorkspace, isWslPath, mergeEnv, parseDotenv } from './env-detect'

test('parseDotenv: comments, export prefix, quotes and escapes', () => {
  const vars = parseDotenv([
    '# a comment',
    '',
    'PLAIN=value',
    'export EXPORTED=yes',
    'SPACED = padded value   ',
    'INLINE=abc # trailing comment',
    'HASH=abc#not-a-comment',
    "SINGLE='keep # and \\n literally'",
    'DOUBLE="line\\nbreak \\"q\\" # kept"',
    'EMPTY=',
    'MULTI="first',
    'second"',
    'not a variable line',
    'PLAIN=overridden'
  ].join('\n'))
  assert.equal(vars.PLAIN, 'overridden')
  assert.equal(vars.EXPORTED, 'yes')
  assert.equal(vars.SPACED, 'padded value')
  assert.equal(vars.INLINE, 'abc')
  assert.equal(vars.HASH, 'abc#not-a-comment')
  assert.equal(vars.SINGLE, 'keep # and \\n literally')
  assert.equal(vars.DOUBLE, 'line\nbreak "q" # kept')
  assert.equal(vars.EMPTY, '')
  assert.equal(vars.MULTI, 'first\nsecond')
  assert.equal(Object.keys(vars).includes('not'), false)
})

test('parseDotenv handles CRLF and a BOM', () => {
  assert.deepEqual(parseDotenv('\uFEFFA=1\r\nB="2"\r\n'), { A: '1', B: '2' })
})

test('mergeEnv: the first file to set a variable wins', () => {
  assert.deepEqual(mergeEnv([{ A: 'env', B: '' }, { A: 'local', C: 'local' }, { C: 'dev', D: 'dev' }]), { A: 'env', B: '', C: 'local', D: 'dev' })
})

test('amqp URL maps to the management port, with URL-encoded user, password and vhost', () => {
  const b = detectBroker({ RABBITMQ_URL: 'amqp://app%40corp:p%40ss%3Aw0rd@mq.internal:5672/orders%2Fv2' })
  assert.deepEqual(b, { url: 'http://mq.internal:15672', username: 'app@corp', password: 'p@ss:w0rd', vhost: 'orders/v2', source: 'RABBITMQ_URL' })
})

test('%2F is the "/" vhost; no path or a bare slash means all vhosts', () => {
  assert.equal(detectBroker({ AMQP_URL: 'amqp://guest:guest@localhost:5672/%2F' })?.vhost, '/')
  assert.equal(detectBroker({ AMQP_URL: 'amqp://guest:guest@localhost:5672/' })?.vhost, '')
  assert.equal(detectBroker({ AMQP_URL: 'amqp://localhost' })?.vhost, '')
  assert.equal(detectBroker({ AMQP_URL: 'amqp://localhost' })?.username, 'guest')
})

test('amqps and port 5671 map to https on 15671', () => {
  assert.equal(detectBroker({ CLOUDAMQP_URL: 'amqps://u:p@bunny.cloudamqp.com/vh' })?.url, 'https://bunny.cloudamqp.com:15671')
  assert.equal(detectBroker({ AMQP_URL: 'amqp://u:p@host:5671/' })?.url, 'https://host:15671')
})

test('an explicit management URL wins for the URL; credentials come from the AMQP URL', () => {
  const b = detectBroker({ RABBITMQ_MANAGEMENT_URL: 'https://admin.example.com:8443', RABBITMQ_URL: 'amqp://svc:secret@mq:5672/app' })
  assert.deepEqual(b, { url: 'https://admin.example.com:8443', username: 'svc', password: 'secret', vhost: 'app', source: 'RABBITMQ_MANAGEMENT_URL' })
  // Credentials inside the management URL are stripped from it.
  assert.equal(detectBroker({ RABBITMQ_MANAGEMENT_URL: 'http://a:b@host:15672/' })?.url, 'http://host:15672')
})

test('RABBITMQ_URL priority over AMQP_URL and CLOUDAMQP_URL; http RABBITMQ_URL counts as management', () => {
  assert.equal(detectBroker({ AMQP_URL: 'amqp://second', RABBITMQ_URL: 'amqp://first' })?.url, 'http://first:15672')
  assert.equal(detectBroker({ RABBITMQ_URL: 'http://mgmt:15672' })?.url, 'http://mgmt:15672')
})

test('host, port, user, password and vhost variables', () => {
  assert.deepEqual(detectBroker({ RABBITMQ_HOST: 'rabbit', RABBITMQ_PORT: '5672', RABBITMQ_USER: 'u', RABBITMQ_PASS: 'p', RABBITMQ_VHOST: '%2F' }),
    { url: 'http://rabbit:15672', username: 'u', password: 'p', vhost: '/', source: 'RABBITMQ_HOST' })
  assert.equal(detectBroker({ RABBITMQ_HOST: 'rabbit', RABBITMQ_PORT: '5671' })?.url, 'https://rabbit:15671')
  assert.equal(detectBroker({ RABBITMQ_HOST: 'rabbit', RABBITMQ_PORT: '15672' })?.url, 'http://rabbit:15672')
  assert.equal(detectBroker({ RABBITMQ_HOST: 'rabbit', RABBITMQ_USERNAME: 'alt', RABBITMQ_PASSWORD: 'pw' })?.username, 'alt')
  // Separate variables override the URL's parts.
  const b = detectBroker({ RABBITMQ_URL: 'amqp://a:b@h/v', RABBITMQ_USER: 'x', RABBITMQ_PASSWORD: 'y', RABBITMQ_VHOST: 'w' })
  assert.deepEqual([b?.username, b?.password, b?.vhost], ['x', 'y', 'w'])
})

test('nothing usable answers null', () => {
  assert.equal(detectBroker({}), null)
  assert.equal(detectBroker({ DATABASE_URL: 'postgres://x' }), null)
  assert.equal(detectBroker({ RABBITMQ_URL: 'redis://nope' }), null)
})

test('WSL and remote workspaces are not read', () => {
  assert.equal(isWslPath('\\\\wsl.localhost\\Ubuntu\\home\\me'), true)
  assert.equal(isWslPath('\\\\WSL$\\Ubuntu\\x'), true)
  assert.equal(isWslPath('//wsl.localhost/Ubuntu/x'), true)
  assert.equal(isWslPath('/home/me/repo'), false)
  assert.equal(isLocalWorkspace({ hostId: 'local', path: '/repo' }), true)
  assert.equal(isLocalWorkspace({ hostId: null, path: 'C:\\repo' }), true)
  assert.equal(isLocalWorkspace({ hostId: 'ssh:box', path: '/repo' }), false)
  assert.equal(isLocalWorkspace({ hostId: 'local', path: '//wsl.localhost/Ubuntu/repo' }), false)
})
