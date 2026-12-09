import { assert, test } from 'orca/testing'
import { parseIni } from './ini'

test('AWS INI keeps default, profile and SSO session sections', () => {
  const sections = parseIni([
    '\uFEFF# AWS config', '[default]', 'region = us-east-1', '',
    '; A named profile', '[profile dev]', 'sso_session=corp', '',
    '[sso-session corp]', 'sso_start_url = https://example.invalid/start', 'sso_region = us-west-2',
  ].join('\r\n'))
  assert.deepEqual(Object.keys(sections), ['default', 'profile dev', 'sso-session corp'])
  assert.equal(sections.default.region, 'us-east-1')
  assert.equal(sections['profile dev'].sso_session, 'corp')
  assert.equal(sections['sso-session corp'].sso_start_url, 'https://example.invalid/start')
  assert.equal(sections['sso-session corp'].sso_region, 'us-west-2')
})

test('AWS INI skips nested keys and preserves shell syntax in values', () => {
  const { dev } = parseIni('[dev]\n  s3 =\n    nested = ignored\n  credential_process = demo "a=b; #"\n')
  assert.equal(dev.nested, undefined)
  assert.equal(dev.credential_process, 'demo "a=b; #"')
})
