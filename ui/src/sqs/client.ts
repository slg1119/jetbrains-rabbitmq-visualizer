import { CredentialError, type CredentialProvider } from './credentials'
import { signRequest } from './sigv4'

export type FetchLike = (url: string, init: { method: string; headers: Record<string, string>; body?: string }) => Promise<{
  status: number; text(): Promise<string>
}>
export type SqsClientConfig = { region: string; endpoint?: string }

export class SqsError extends Error {
  constructor(message: string, readonly status: number | null, readonly awsCode?: string) {
    super(message)
    this.name = 'SqsError'
  }
}

function errorCode(value: unknown): string | undefined {
  if (!value || typeof value !== 'object') return
  const body = value as Record<string, unknown>
  const type = body.__type ?? body.code ?? body.Code
  if (typeof type !== 'string') return
  const code = type.split('#').at(-1)
  if (code && /^[A-Za-z][A-Za-z0-9.]{0,99}$/.test(code)) return code
}

export function sqsClient(cfg: SqsClientConfig, credentials: CredentialProvider, deps: { fetch?: FetchLike; now?: () => number } = {}) {
  const fetchRequest: FetchLike = deps.fetch ?? ((url, init) => fetch(url, { ...init, redirect: 'error' }))
  const now = deps.now ?? Date.now

  async function request<T>(service: 'sqs' | 'monitoring', target: string, input: Record<string, unknown>): Promise<T> {
    try {
      const keys = await credentials.get()
      const url = new URL((service === 'sqs' && cfg.endpoint) || `https://${service}.${cfg.region}.amazonaws.com/`).href
      const method = 'POST', body = JSON.stringify(input)
      const headers = signRequest({ url, method, body, region: cfg.region, service, credentials: keys, now: new Date(now()),
        headers: { 'content-type': 'application/x-amz-json-1.0', 'x-amz-target': target }
      })
      const response = await fetchRequest(url, { method, body, headers })
      const raw = await response.text()
      if (response.status < 200 || response.status >= 300) {
        let code: string | undefined
        try { code = errorCode(JSON.parse(raw)) } catch { /* AWS can return non-JSON errors. */ }
        // AWS and compatible endpoints can echo request details. Expose only the status and a safe code.
        if ([keys.accessKeyId, keys.secretAccessKey, keys.sessionToken].some(key => key && code?.includes(key))) code = undefined
        throw new SqsError(`AWS ${service} request failed (HTTP ${response.status}).`, response.status, code)
      }
      try { return (raw.trim() ? JSON.parse(raw) : {}) as T } catch {
        throw new SqsError(`AWS ${service} returned invalid JSON.`, response.status)
      }
    } catch (error) {
      if (error instanceof SqsError || error instanceof CredentialError) throw error
      throw new SqsError(`Could not complete the AWS ${service} request.`, null)
    }
  }

  return {
    call: <T>(action: string, body: Record<string, unknown>) => request<T>('sqs', `AmazonSQS.${action}`, body),
    cloudwatch: <T>(action: string, body: Record<string, unknown>) => request<T>('monitoring', `GraniteServiceVersion20100801.${action}`, body)
  }
}
