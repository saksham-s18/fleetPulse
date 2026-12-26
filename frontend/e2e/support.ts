import { expect, test as base, type APIRequestContext, type Page } from '@playwright/test'

export { expect }

/** Accounts of e2e/backend.py; they exist only in its database. */
export type Person =
  | 'owner'
  | 'manager'
  | 'dispatcher'
  | 'analyst'
  | 'both'
  | 'dormant'
  | 'fresh'
  | 'revoked'
  | 'nobody'
  | 'founder'
  | 'clerk'

export const PASSWORD = 'correct-horse-battery-staple'

/**
 * A browser in which the built-in map is used, nothing outside the application is
 * loaded, and no script error, server error or unexpected address goes unnoticed.
 */
export const test = base.extend<{ watched: undefined }>({
  watched: [
    async ({ context, baseURL }, use) => {
      const problems: string[] = []
      await context.route('**/config.json', (route) =>
        route.fulfill({ json: { mapTiles: null, liveRefreshSeconds: 5, selfRegistration: true } }),
      )
      context.on('request', (request) => {
        const url = new URL(request.url())
        if (url.protocol.startsWith('http') && url.origin !== baseURL)
          problems.push(`request to ${url.origin}`)
      })
      context.on('response', (response) => {
        if (response.status() >= 500) problems.push(`${response.status()} ${response.url()}`)
      })
      context.on('weberror', (error) => problems.push(error.error().message))
      context.on('console', (message) => {
        // Chrome reports every 4xx answer itself; the tests look at how they are handled.
        if (message.type() === 'error' && !message.text().startsWith('Failed to load resource'))
          problems.push(message.text())
      })
      await use(undefined)
      expect(problems).toEqual([])
    },
    { auto: true },
  ],
})

export async function signIn(page: Page, person: Person, path = '/') {
  await page.goto(path)
  await page.getByLabel('E-mail').fill(`${person}@example.test`)
  await page.getByLabel('Password').fill(PASSWORD)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByLabel('Password')).toBeHidden()
}

export const heading = (page: Page, name: string | RegExp) =>
  page.getByRole('heading', { level: 1, name })

export const menu = (page: Page) => page.getByRole('navigation', { name: 'Main' })

/** A name nobody else uses, also when the same backend serves a second run. */
export const unique = (prefix: string) => `${prefix}${Date.now().toString(36).toUpperCase()}`

/** The API as the owner of Nordlicht Logistics, to act while somebody else is looking. */
export async function asOwner(request: APIRequestContext) {
  const login = await request.post('/api/v1/auth/login', {
    data: { email: 'owner@example.test', password: PASSWORD },
  })
  const { access_token: token } = (await login.json()) as { access_token: string }
  const headers = { Authorization: `Bearer ${token}` }
  const mine = await request.get('/api/v1/organizations', { headers })
  const [first] = (await mine.json()) as { organization: { id: string } }[]
  const base = `/api/v1/organizations/${first?.organization.id ?? ''}`
  return {
    /** Where a vehicle was a moment ago. */
    position: async (registration: string) => {
      const found = await request.get('/api/v1/vehicles', {
        headers,
        params: { q: registration },
      })
      const { items } = (await found.json()) as { items: { id: string }[] }
      const position = await request.get(`/api/v1/locations/${items[0]?.id ?? ''}`, { headers })
      return (await position.json()) as { latitude: number; longitude: number }
    },
    get: async <T>(path: string) => {
      const response = await request.get(base + path, { headers })
      expect(response.ok()).toBe(true)
      return (await response.json()) as T
    },
    post: async (path: string) => {
      const response = await request.post(base + path, { headers, data: {} })
      expect(response.ok()).toBe(true)
    },
  }
}
