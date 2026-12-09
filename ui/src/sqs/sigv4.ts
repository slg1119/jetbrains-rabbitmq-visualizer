import { createHash, createHmac } from 'node:crypto'

export type AwsCredentials = {
  accessKeyId: string
  secretAccessKey: string
  sessionToken?: string
  expiration?: number // Epoch milliseconds.
}

export type SignInput = {
  method: string
  url: string
  headers: Record<string, string>
  body: string
  region: string
  service: string
  credentials: AwsCredentials
  now: Date
}

function encode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, char => `%${char.charCodeAt(0).toString(16).toUpperCase()}`)
}

function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex')
}

export function signingKey(secret: string, yyyymmdd: string, region: string, service: string): Uint8Array {
  const dateKey = createHmac('sha256', `AWS4${secret}`).update(yyyymmdd).digest()
  const regionKey = createHmac('sha256', dateKey).update(region).digest()
  const serviceKey = createHmac('sha256', regionKey).update(service).digest()
  return createHmac('sha256', serviceKey).update('aws4_request').digest()
}

/** Returns a new header map with normalized names and the signing headers. */
export function signRequest(input: SignInput): Record<string, string> {
  const { credentials, region, service } = input
  const url = new URL(input.url)
  const amzDate = input.now.toISOString().replace(/[-:]|\.\d{3}/g, '')
  const date = amzDate.slice(0, 8)
  const headers: Record<string, string> = Object.fromEntries(
    Object.entries(input.headers).map(([name, value]) => [name.toLowerCase(), value.trim().replace(/\s+/g, ' ')]),
  )
  delete headers.authorization
  headers.host = url.host
  headers['x-amz-date'] = amzDate
  if (credentials.sessionToken) headers['x-amz-security-token'] = credentials.sessionToken

  const names = Object.keys(headers).sort()
  const signedHeaders = names.join(';')
  const canonicalHeaders = names.map(name => `${name}:${headers[name]}\n`).join('')
  const path = url.pathname.split('/').map(segment => encode(decodeURIComponent(segment))).join('/') || '/'
  const query: [string, string][] = []
  // A raw plus in a URI query is a plus. URLSearchParams normally treats it as form-encoded space.
  const params = new URLSearchParams(url.search.replace(/\+/g, '%2B'))
  params.forEach((value, name) => query.push([encode(name), encode(value)]))
  // Sort encoded names and then values, before adding the '=' delimiter.
  query.sort(([leftName, leftValue], [rightName, rightValue]) => {
    if (leftName !== rightName) return leftName < rightName ? -1 : 1
    return leftValue < rightValue ? -1 : Number(leftValue > rightValue)
  })
  const canonicalQuery = query.map(([name, value]) => `${name}=${value}`).join('&')
  const request = [input.method.toUpperCase(), path, canonicalQuery, canonicalHeaders, signedHeaders, sha256(input.body)].join('\n')

  const algorithm = 'AWS4-HMAC-SHA256'
  const scope = `${date}/${region}/${service}/aws4_request`
  const stringToSign = [algorithm, amzDate, scope, sha256(request)].join('\n')
  const key = signingKey(credentials.secretAccessKey, date, region, service)
  const signature = createHmac('sha256', key).update(stringToSign).digest('hex')
  headers.authorization = `${algorithm} Credential=${credentials.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`
  return headers
}
