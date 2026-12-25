import { setupServer } from 'msw/node'
import { afterAll, afterEach, beforeAll } from 'vitest'
import { resetClient } from '@/api/client'

export const server = setupServer()

/** Answers requests in this test file; an unexpected one fails the test. */
export function mockApi() {
  beforeAll(() => server.listen({ onUnhandledFrame: 'error' }))
  afterEach(() => {
    server.resetHandlers()
    resetClient()
  })
  afterAll(() => server.close())
}
