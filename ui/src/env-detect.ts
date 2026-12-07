// Workspace .env auto-detection: pure parser (no imports, no I/O). The worker reads the files
// (src/worker.ts, `detectWorkspace`) and turns what this finds into a transient profile.

/** Files read from the workspace root, in priority order: the first one to set a variable wins. */
export const ENV_FILES = ['.env', '.env.local', '.env.development'] as const
/** Larger files are skipped unread. */
export const MAX_ENV_BYTES = 256 * 1024

export type EnvVars = Record<string, string>

/** A broker found in the variables. `password` stays in the worker; never post or log it. */
export type DetectedBroker = {
  /** Management API base URL, without credentials. */
  url: string
  username: string
  password: string
  /** Empty: all virtual hosts. */
  vhost: string
  /** The variable the URL came from (e.g. RABBITMQ_URL). */
  source: string
}

/**
 * Parses dotenv text: `KEY=value` lines, `export` prefix, `#` comments (whole line, or after
 * whitespace in an unquoted value), single quotes (literal) and double quotes (\n \t \" \\ escapes).
 * Later lines in the same file override earlier ones, as dotenv does.
 */
export function parseDotenv(text: string): EnvVars {
  const out: EnvVars = {}
  const lines = text.replace(/^\uFEFF/, '').split(/\r?\n/)
  for (let i = 0; i < lines.length; i++) {
    const m = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_.]*)\s*=\s*(.*)$/.exec(lines[i])
    if (!m) continue
    const [, key, rest] = m
    let value: string
    const quote = rest[0]
    if (quote === '"' || quote === "'" || quote === '`') {
      // A quoted value may span lines until its closing quote.
      let body = rest.slice(1)
      let end = closingQuote(body, quote)
      while (end < 0 && i + 1 < lines.length) {
        body += '\n' + lines[++i]
        end = closingQuote(body, quote)
      }
      value = end < 0 ? body : body.slice(0, end)
      if (quote === '"') value = value.replace(/\\([nrt"\\$])/g, (_, c: string) => c === 'n' ? '\n' : c === 'r' ? '\r' : c === 't' ? '\t' : c)
    } else {
      value = rest.replace(/(^|\s)#.*$/, '').trim()
    }
    out[key] = value
  }
  return out
}

function closingQuote(body: string, quote: string): number {
  for (let i = 0; i < body.length; i++) {
    if (quote === '"' && body[i] === '\\') { i++; continue }
    if (body[i] === quote) return i
  }
  return -1
}

/** Merges files in priority order: the first file to define a variable wins. */
export function mergeEnv(files: EnvVars[]): EnvVars {
  const out: EnvVars = {}
  for (const vars of files) for (const [k, v] of Object.entries(vars)) if (!(k in out)) out[k] = v
  return out
}

function decode(part: string): string {
  try { return decodeURIComponent(part) } catch { return part }
}

type Parsed = { scheme: string; host: string; port: number | null; username: string; password: string; vhost: string | null }

/** Parses `scheme://user:pass@host:port/vhost` by hand: Node's URL leaves non-special schemes' parts encoded inconsistently. */
function parseUrl(raw: string): Parsed | null {
  const m = /^([a-z][a-z0-9+.-]*):\/\/(?:([^@/?#]*)@)?(\[[^\]]+\]|[^:/?#]*)(?::(\d+))?(\/[^?#]*)?/i.exec(raw.trim())
  if (!m || !m[3]) return null
  const [, scheme, userinfo, host, port, path] = m
  const colon = userinfo === undefined ? -1 : userinfo.indexOf(':')
  return {
    scheme: scheme.toLowerCase(),
    host,
    port: port ? Number(port) : null,
    username: userinfo === undefined ? '' : decode(colon < 0 ? userinfo : userinfo.slice(0, colon)),
    password: colon < 0 || userinfo === undefined ? '' : decode(userinfo.slice(colon + 1)),
    // "/" or no path: the broker's default; "/%2F" is the "/" vhost.
    vhost: path === undefined || path === '/' ? null : decode(path.slice(1))
  }
}

/** AMQP port → management base URL: 5671 or amqps → https on 15671, else http on 15672. */
function managementFor(host: string, port: number | null, tls: boolean): string {
  if (port === 15672 || port === 15671) return `${port === 15671 || tls ? 'https' : 'http'}://${host}:${port}`
  return tls || port === 5671 ? `https://${host}:15671` : `http://${host}:15672`
}

const AMQP_VARS = ['RABBITMQ_URL', 'AMQP_URL', 'CLOUDAMQP_URL'] as const

/**
 * Finds a broker in env variables. RABBITMQ_MANAGEMENT_URL (credentials stripped) wins for the URL;
 * else the first AMQP URL (RABBITMQ_URL, AMQP_URL, CLOUDAMQP_URL) maps to its management port;
 * else RABBITMQ_HOST (+ RABBITMQ_PORT). RABBITMQ_USER/USERNAME, RABBITMQ_PASS/PASSWORD and
 * RABBITMQ_VHOST override the URLs' parts. Null when nothing names a host.
 */
export function detectBroker(vars: EnvVars): DetectedBroker | null {
  const get = (k: string) => (vars[k] ?? '').trim()
  let url = ''
  let source = ''
  let username = '', password = '', vhost: string | null = null
  const take = (p: Parsed) => {
    if (!username && p.username) username = p.username
    if (!password && p.password) password = p.password
    if (vhost === null && p.vhost !== null) vhost = p.vhost
  }
  const mgmt = get('RABBITMQ_MANAGEMENT_URL')
  const mgmtParsed = mgmt ? parseUrl(mgmt) : null
  if (mgmtParsed && (mgmtParsed.scheme === 'http' || mgmtParsed.scheme === 'https')) {
    url = `${mgmtParsed.scheme}://${mgmtParsed.host}${mgmtParsed.port ? `:${mgmtParsed.port}` : ''}`
    source = 'RABBITMQ_MANAGEMENT_URL'
    username = mgmtParsed.username
    password = mgmtParsed.password
  }
  for (const key of AMQP_VARS) {
    const p = get(key) ? parseUrl(get(key)) : null
    if (!p) continue
    if (p.scheme === 'http' || p.scheme === 'https') {
      // Some projects put the management URL in RABBITMQ_URL.
      if (!url) { url = `${p.scheme}://${p.host}${p.port ? `:${p.port}` : ''}`; source = key }
      take({ ...p, vhost: null })
    } else if (p.scheme === 'amqp' || p.scheme === 'amqps') {
      if (!url) { url = managementFor(p.host, p.port, p.scheme === 'amqps'); source = key }
      take(p)
    } else continue
    break
  }
  if (!url) {
    const host = get('RABBITMQ_HOST')
    if (!host) return null
    if (/^https?:\/\//i.test(host)) {
      const p = parseUrl(host)
      if (!p) return null
      url = `${p.scheme}://${p.host}${p.port ? `:${p.port}` : ''}`
    } else {
      const port = /^\d+$/.test(get('RABBITMQ_PORT')) ? Number(get('RABBITMQ_PORT')) : null
      url = managementFor(host.replace(/^amqps?:\/\//i, ''), port, /^amqps:/i.test(host))
    }
    source = 'RABBITMQ_HOST'
  }
  const user = get('RABBITMQ_USER') || get('RABBITMQ_USERNAME')
  const pass = vars.RABBITMQ_PASS ?? vars.RABBITMQ_PASSWORD
  const vh = vars.RABBITMQ_VHOST
  return {
    url,
    username: user || username || 'guest',
    password: pass !== undefined && pass !== '' ? pass : password,
    vhost: vh !== undefined ? decode(vh.trim()) : vhost ?? '',
    source
  }
}

/** A Windows path inside WSL, which the worker cannot read as a local path. */
export function isWslPath(path: string): boolean {
  const p = path.toLowerCase()
  return p.startsWith('\\\\wsl.localhost\\') || p.startsWith('\\\\wsl$\\') || p.startsWith('//wsl.localhost/') || p.startsWith('//wsl$/')
}

/** Whether a workspace's files are on this machine (hostId local or null, not a WSL UNC path). */
export function isLocalWorkspace(ws: { hostId: string | null; path: string }): boolean {
  return (ws.hostId === 'local' || ws.hostId === null) && !!ws.path && !isWslPath(ws.path)
}
