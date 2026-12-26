import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ApiError } from './errors'
import { SessionManager } from './session'

/** An unsigned token: the client reads only whose it is, never trusts it. */
function token(user: string, serial: number) {
  return `h.${btoa(JSON.stringify({ sub: user, serial }))}.s`
}

function answer(status: number, body?: unknown) {
  return new Response(body === undefined ? null : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

const refused = () =>
  answer(401, { error: { code: 'unauthorized', message: 'No session.', details: null } })

let serial = 0
const issued = (user = 'u1', expires_in = 900) =>
  answer(200, { access_token: token(user, ++serial), token_type: 'bearer', expires_in })

let fetchMock: ReturnType<typeof vi.fn<typeof fetch>>
let session: SessionManager

beforeEach(() => {
  serial = 0
  fetchMock = vi.fn<typeof fetch>()
  vi.stubGlobal('fetch', fetchMock)
  session = new SessionManager()
})

afterEach(() => {
  session.dispose()
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

function requests() {
  return fetchMock.mock.calls.map(([input, init]) => {
    const request = new Request(input, init)
    return {
      line: `${request.method} ${new URL(request.url).pathname}`,
      headers: request.headers,
    }
  })
}

describe('signing in', () => {
  it('keeps the token in memory and out of browser storage', async () => {
    fetchMock.mockResolvedValueOnce(issued())

    await session.signIn('a@example.test', 'secret-password')

    expect(await session.accessToken()).toBe(token('u1', 1))
    const stored = [localStorage, sessionStorage]
      .flatMap((storage) =>
        Array.from(storage, (_, index) => storage.getItem(storage.key(index) ?? '')),
      )
      .join()
    expect(stored).not.toContain(token('u1', 1))
    expect(stored).not.toContain('secret-password')
    expect(requests()[0]?.headers.get('X-FleetPulse-Client')).toBe('web')
  })

  it('reports why it failed', async () => {
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({ error: { code: 'rate_limited', message: 'Later.', details: null } }),
        { status: 429, headers: { 'Retry-After': '42' } },
      ),
    )

    const failure = await session.signIn('a@example.test', 'x').catch((error: unknown) => error)

    expect(failure).toBeInstanceOf(ApiError)
    expect(failure).toMatchObject({ status: 429, code: 'rate_limited', retryAfter: 42 })
  })
})

describe('renewing', () => {
  it('sends one request however many callers wait', async () => {
    fetchMock.mockImplementation(() => Promise.resolve(issued()))

    const tokens = await Promise.all([
      session.accessToken(),
      session.accessToken(),
      session.accessToken(),
    ])

    // A second request with the same cookie would be replay and end every session.
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(new Set(tokens).size).toBe(1)
  })

  it('renews before the token expires, not after', async () => {
    vi.useFakeTimers()
    fetchMock.mockImplementation(() => Promise.resolve(issued('u1', 900)))
    const first = await session.accessToken()

    vi.advanceTimersByTime(800_000)
    expect(await session.accessToken()).toBe(first)
    vi.advanceTimersByTime(80_000)
    expect(await session.accessToken()).not.toBe(first)
  })

  it('renews a token the server refused, but only once for that token', async () => {
    fetchMock.mockImplementation(() => Promise.resolve(issued()))
    const first = await session.accessToken()

    const [a, b] = await Promise.all([session.renew(first), session.renew(first)])
    const late = await session.renew(first)

    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(a).toBe(b)
    expect(late).toBe(a)
  })

  it('ends the session when the server refuses to renew it', async () => {
    const ended = vi.fn()
    session.subscribe(ended)
    fetchMock.mockResolvedValueOnce(issued())
    const first = await session.accessToken()
    fetchMock.mockResolvedValueOnce(refused())

    expect(await session.renew(first)).toBeNull()
    expect(ended).toHaveBeenCalledWith('expired')
  })

  it('does not end the session because the network is down', async () => {
    const ended = vi.fn()
    session.subscribe(ended)
    fetchMock.mockResolvedValueOnce(issued())
    const first = await session.accessToken()
    fetchMock.mockRejectedValueOnce(new TypeError('Failed to fetch'))

    await expect(session.renew(first)).rejects.toMatchObject({ code: 'network' })
    expect(ended).not.toHaveBeenCalled()
    fetchMock.mockResolvedValueOnce(issued())
    expect(await session.renew(first)).not.toBeNull()
  })

  it('waits for the answer to a request that a reload interrupted', async () => {
    vi.useFakeTimers()
    // Left behind by a page that was closed while it was renewing: its cookie may
    // still be on the way, and using the old one again would be replay.
    localStorage.setItem('fleetpulse.renewing', String(Date.now() - 500))
    fetchMock.mockImplementation(() => Promise.resolve(issued()))

    const pending = session.accessToken()
    await vi.advanceTimersByTimeAsync(1_000)
    expect(fetchMock).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(2_000)

    expect(await pending).toBe(token('u1', 1))
    expect(localStorage.getItem('fleetpulse.renewing')).toBeNull()
  })

  it('waits as well when the browser reports the interrupted request as failed', async () => {
    vi.useFakeTimers()
    // Leaving the page can do that before its scripts stop. The API may have answered.
    fetchMock.mockRejectedValueOnce(new TypeError('Failed to fetch'))
    await expect(session.accessToken()).rejects.toMatchObject({ code: 'network' })

    const next = new SessionManager()
    fetchMock.mockImplementation(() => Promise.resolve(issued()))
    const pending = next.accessToken()
    await vi.advanceTimersByTimeAsync(1_000)
    expect(fetchMock).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(2_000)

    expect(await pending).toBe(token('u1', 1))
    next.dispose()
  })

  it('announces that the cookie now belongs to somebody else', async () => {
    const changed = vi.fn()
    session.subscribe(changed)
    fetchMock.mockResolvedValueOnce(issued('u1'))
    const first = await session.accessToken()
    fetchMock.mockResolvedValueOnce(issued('u2'))

    await session.renew(first)

    expect(changed).toHaveBeenCalledWith('replaced')
  })
})

describe('signing out', () => {
  it('forgets the token even when the server cannot be reached', async () => {
    fetchMock.mockResolvedValueOnce(issued())
    await session.signIn('a@example.test', 'x')
    fetchMock.mockRejectedValueOnce(new TypeError('Failed to fetch'))

    await expect(session.signOut()).rejects.toMatchObject({ code: 'network' })

    fetchMock.mockResolvedValueOnce(refused())
    expect(await session.accessToken()).toBeNull()
  })

  it('is done even if the page is closed at once', async () => {
    fetchMock.mockResolvedValueOnce(answer(204))
    await session.signOut()
    expect(fetchMock.mock.lastCall?.[1]).toMatchObject({ method: 'DELETE', keepalive: true })
  })

  it('tells the other tabs', async () => {
    const other = new SessionManager()
    const heard = vi.fn()
    other.subscribe(heard)
    fetchMock.mockResolvedValueOnce(issued())
    await session.signIn('a@example.test', 'x')
    fetchMock.mockResolvedValueOnce(answer(204))

    await session.signOut()

    await vi.waitFor(() => expect(heard).toHaveBeenCalledWith('signed-out'))
    other.dispose()
  })
})
