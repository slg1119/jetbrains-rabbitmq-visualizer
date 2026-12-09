import { assert, test } from 'orca/testing'
import { signRequest, signingKey, type SignInput } from './sigv4'

const credentials = {
  accessKeyId: 'AKIDEXAMPLE',
  secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY',
}
const vanilla: SignInput = {
  method: 'GET', url: 'https://example.amazonaws.com/',
  headers: { Host: 'example.amazonaws.com', 'X-Amz-Date': '20150830T123600Z' },
  body: '', region: 'us-east-1', service: 'service', credentials,
  now: new Date('2015-08-30T12:36:00Z'),
}

test('SigV4 matches the AWS get-vanilla vector', () => {
  assert.equal(signRequest(vanilla).authorization,
    'AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31')
})

test('SigV4 matches the IAM ListUsers signing key and signature', () => {
  const key = signingKey(credentials.secretAccessKey, '20150830', 'us-east-1', 'iam')
  assert.equal(Array.from(key, byte => byte.toString(16).padStart(2, '0')).join(''),
    'c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9')
  const headers = signRequest({ ...vanilla, service: 'iam',
    url: 'https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08',
    headers: { Host: 'iam.amazonaws.com', 'Content-Type': 'application/x-www-form-urlencoded; charset=utf-8', 'X-Amz-Date': '20150830T123600Z' },
  })
  assert.equal(headers.authorization,
    'AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7')
})

test('SigV4 matches the SQS JSON vector and signs its session token', () => {
  const sessionToken = 'FQoGZXIvYXdzEXAMPLETOKEN'
  const headers = signRequest({ ...vanilla, method: 'POST', service: 'sqs',
    url: 'https://sqs.us-east-1.amazonaws.com/', now: new Date('2026-12-09T01:02:03Z'),
    body: '{"QueueNamePrefix":"orders"}', credentials: { ...credentials, sessionToken },
    headers: { Host: 'sqs.us-east-1.amazonaws.com', 'Content-Type': 'application/x-amz-json-1.0',
      'X-Amz-Date': '20261209T010203Z', 'X-Amz-Target': 'AmazonSQS.ListQueues', 'X-Amz-Security-Token': sessionToken },
  })
  assert.equal(headers.authorization,
    'AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261209/us-east-1/sqs/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, Signature=0bae48b534380db0a7d22c12dc8bca0809e14408eefd844b277498965df74d40')
  assert.equal(headers['x-amz-security-token'], sessionToken)
  assert.equal(headers['x-amz-content-sha256'], undefined)
})

test('SigV4 sorts duplicate query keys by value', () => {
  const headers = signRequest({ ...vanilla, url: `${vanilla.url}?b=2&a=1&a=0` })
  // The signed canonical query is a=0&a=1&b=2.
  assert.match(headers.authorization, /Signature=dd8989ad10d82ea70aa7459f287d94a3f9b1395e5652d0d4bfc536b8fb4279f7$/)
})

test('SigV4 canonicalizes a literal query plus as %2B', () => {
  assert.equal(signRequest({ ...vanilla, url: `${vanilla.url}?prefix=a+b` }).authorization,
    signRequest({ ...vanilla, url: `${vanilla.url}?prefix=a%2Bb` }).authorization)
})

test('SigV4 encodes path segments and normalizes header whitespace', () => {
  const headers = signRequest({ ...vanilla, url: `${vanilla.url}foo bar/`, headers: { 'X-Example': '  one\t  two ' } })
  // The signed path is /foo%20bar/ and the canonical header value is one two.
  assert.match(headers.authorization, /Signature=e38f6a8970d6fcabe5105304899be3d40305dac01126a5a1010047dfa7b24d87$/)
})
