import { defineConfig, devices } from '@playwright/test'

/**
 * End-to-end tests of the production build against the real API, which e2e/backend.py
 * starts with a database of its own. It needs a PostgreSQL and a Redis server:
 *
 *   E2E_DATABASE_URL, E2E_REDIS_URL   see e2e/backend.py
 *   E2E_CHANNEL                       an installed browser, default "chrome"
 *   PYTHON                            default: the repository's virtual environment
 */
const API = `http://127.0.0.1:${process.env.E2E_API_PORT ?? '8010'}`
const APP = 'http://127.0.0.1:4173'
const python =
  process.env.PYTHON ??
  (process.platform === 'win32' ? '.venv\\Scripts\\python' : '.venv/bin/python')

export default defineConfig({
  testDir: './e2e',
  // The fleet is shared: tests change only what they created or what is theirs alone.
  fullyParallel: false,
  workers: 2,
  forbidOnly: !!process.env.CI,
  // A second try would hide a race, so there is none.
  retries: 0,
  reporter: process.env.CI ? [['list'], ['html', { open: 'never' }]] : 'list',
  timeout: 45_000,
  expect: { timeout: 10_000 },
  use: {
    ...devices['Desktop Chrome'],
    channel: process.env.E2E_CHANNEL ?? 'chrome',
    baseURL: APP,
    viewport: { width: 1280, height: 900 },
    locale: 'en-GB',
    timezoneId: 'America/New_York',
    trace: 'retain-on-failure',
  },
  webServer: [
    {
      command: `${python} frontend/e2e/backend.py`,
      cwd: '..',
      url: `${API}/health/live`,
      reuseExistingServer: !process.env.CI,
      timeout: 120_000,
    },
    {
      command: 'npm run build && npm run preview',
      url: APP,
      env: { FLEETPULSE_API_URL: API },
      reuseExistingServer: !process.env.CI,
      timeout: 180_000,
    },
  ],
})
