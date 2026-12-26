import { networkError, readError } from './errors'
import type { components } from './schema'

/**
 * Why a session is over: `expired` (the API no longer renews it), `signed-out`
 * (here or in another tab) or `replaced` (somebody else signed in in this browser).
 */
export type SessionEnd = 'expired' | 'signed-out' | 'replaced'

type AccessToken = components['schemas']['AccessToken']
type Listener = (reason: SessionEnd) => void
type TabMessage = { type: 'signed-in'; user: string | null } | { type: 'signed-out' }

const ENDPOINT = '/api/v1/auth/session'
const LOCK = 'fleetpulse.session'
const RENEWING = 'fleetpulse.renewing'
/** Renew this long before the token expires. */
const EARLY_MS = 30_000
/** How long the answer to a renewal cut off by a reload may still be under way. */
const INTERRUPTED_MS = 2_500

/**
 * The signed-in session of this browser.
 *
 * The refresh token is an HttpOnly cookie that no script can read. The access token
 * lives in this object only, never in browser storage, so it is gone after a reload
 * and fetched again with the cookie.
 *
 * The cookie works once: the API answers a second use with the end of *all* the
 * user's sessions. Renewals are therefore strictly one at a time, across tabs (web
 * locks) and across a reload that interrupted one (`RENEWING`, which holds a time
 * and nothing secret).
 */
export class SessionManager {
  #token: string | null = null
  #user: string | null = null
  #expiresAt = 0
  #renewal: Promise<string | null> | null = null
  readonly #listeners = new Set<Listener>()
  readonly #tabs = new BroadcastChannel('fleetpulse.session')

  constructor() {
    this.#tabs.onmessage = (event: MessageEvent<TabMessage>) => {
      if (event.data.type === 'signed-out') this.#end('signed-out')
      else if (this.#user !== null && event.data.user !== this.#user) this.#end('replaced')
    }
  }

  dispose() {
    this.#tabs.close()
    this.#listeners.clear()
  }

  subscribe(listener: Listener): () => void {
    this.#listeners.add(listener)
    return () => this.#listeners.delete(listener)
  }

  async signIn(email: string, password: string): Promise<void> {
    const response = await send('POST', '', { email, password })
    if (!response.ok) throw await readError(response)
    this.#start((await response.json()) as AccessToken)
    this.#tabs.postMessage({ type: 'signed-in', user: this.#user } satisfies TabMessage)
  }

  /** Forgets the session here in any case; throws when the API could not be told. */
  async signOut(): Promise<void> {
    this.#end('signed-out')
    this.#tabs.postMessage({ type: 'signed-out' } satisfies TabMessage)
    const response = await exclusively(() => send('DELETE', ''))
    if (!response.ok) throw await readError(response)
  }

  /** A usable access token, or `null` when nobody is signed in. */
  async accessToken(): Promise<string | null> {
    if (this.#token !== null && Date.now() < this.#expiresAt - EARLY_MS) return this.#token
    return this.#renewOnce()
  }

  /** The token to use instead of `refused`, or `null` when the session is over. */
  async renew(refused: string | null): Promise<string | null> {
    if (this.#token !== null && this.#token !== refused) return this.#token
    return this.#renewOnce()
  }

  #renewOnce(): Promise<string | null> {
    this.#renewal ??= exclusively(() => this.#requestRenewal()).finally(() => {
      this.#renewal = null
    })
    return this.#renewal
  }

  async #requestRenewal(): Promise<string | null> {
    const interrupted = Number(localStorage.getItem(RENEWING))
    const wait = interrupted + INTERRUPTED_MS - Date.now()
    if (wait > 0 && wait <= INTERRUPTED_MS) await new Promise((done) => setTimeout(done, wait))

    localStorage.setItem(RENEWING, String(Date.now()))
    // Without an answer the mark stays: whether the cookie was used is not known then.
    const response = await send('POST', '/refresh')
    localStorage.removeItem(RENEWING)
    if (response.status === 401) {
      this.#end('expired')
      return null
    }
    if (!response.ok) throw await readError(response)

    const before = this.#user
    this.#start((await response.json()) as AccessToken)
    if (before !== null && before !== this.#user) {
      // Whatever is on screen belongs to the user before.
      this.#end('replaced')
      return null
    }
    return this.#token
  }

  #start(issued: AccessToken) {
    this.#token = issued.access_token
    this.#user = subject(issued.access_token)
    this.#expiresAt = Date.now() + issued.expires_in * 1000
  }

  #end(reason: SessionEnd) {
    this.#token = null
    this.#user = null
    this.#expiresAt = 0
    for (const listener of this.#listeners) listener(reason)
  }
}

async function send(method: string, path: string, body?: unknown): Promise<Response> {
  try {
    return await fetch(new URL(ENDPOINT + path, window.location.origin), {
      method,
      credentials: 'same-origin',
      // Lets the answer, and its cookie, arrive when the page is closed meanwhile.
      keepalive: true,
      headers: {
        'X-FleetPulse-Client': 'web',
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? null : JSON.stringify(body),
    })
  } catch {
    throw networkError()
  }
}

/** Runs `work` in one tab at a time. Browsers without web locks run it directly. */
function exclusively<T>(work: () => Promise<T>): Promise<T> {
  if (!('locks' in navigator)) return work()
  return navigator.locks.request(LOCK, work)
}

/** Whose token it is. Read for comparison only; the API is what verifies tokens. */
function subject(token: string): string | null {
  try {
    const payload = (token.split('.')[1] ?? '').replaceAll('-', '+').replaceAll('_', '/')
    const claims = JSON.parse(atob(payload)) as { sub?: unknown }
    return typeof claims.sub === 'string' ? claims.sub : null
  } catch {
    return null
  }
}
