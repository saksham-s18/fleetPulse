import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import { server, mockApi } from '@/test/server'
import { api, call, selectOrganization, session } from './client'
import { ApiError } from './errors'

mockApi()

const SESSION = '*/api/v1/auth/session'

function issue() {
  let serial = 0
  server.use(
    http.post(`${SESSION}/refresh`, () =>
      HttpResponse.json({
        access_token: `h.e30.${++serial}`,
        token_type: 'bearer',
        expires_in: 900,
      }),
    ),
  )
}

describe('calling the API', () => {
  it('sends the access token and the selected organization', async () => {
    issue()
    selectOrganization('org-1')
    let seen: Headers | undefined
    server.use(
      http.get('*/api/v1/roles', ({ request }) => {
        seen = request.headers
        return HttpResponse.json([])
      }),
    )

    await call(api.GET('/api/v1/roles'))

    expect(seen?.get('Authorization')).toMatch(/^Bearer h\./)
    expect(seen?.get('X-Organization-ID')).toBe('org-1')
  })

  it('renews a refused token once and repeats the same request, body included', async () => {
    issue()
    const bodies: unknown[] = []
    const tokens: (string | null)[] = []
    server.use(
      http.post('*/api/v1/vehicles', async ({ request }) => {
        tokens.push(request.headers.get('Authorization'))
        bodies.push(await request.json())
        return tokens.length === 1
          ? HttpResponse.json(
              { error: { code: 'unauthorized', message: 'Expired.', details: null } },
              { status: 401 },
            )
          : HttpResponse.json({ id: 'v1' }, { status: 201 })
      }),
    )

    const body = { registration_number: 'B-FP 1', vehicle_type: 'van' }
    await call(api.POST('/api/v1/vehicles', { body }))

    expect(bodies).toEqual([body, body])
    expect(tokens[0]).not.toBe(tokens[1])
  })

  it.each([
    { status: 500, code: 'internal_error', text: 'Broken. Reference for support: c0ffee-1' },
    { status: 409, code: 'conflict', text: 'Broken.' },
  ])(
    'names the request in the logs when the fault is ours: $status',
    async ({ status, code, text }) => {
      issue()
      server.use(
        http.get('*/api/v1/roles', () =>
          HttpResponse.json(
            { error: { code, message: 'Broken.', details: null } },
            { status, headers: { 'X-Correlation-ID': 'c0ffee-1' } },
          ),
        ),
      )

      await expect(call(api.GET('/api/v1/roles'))).rejects.toThrow(new ApiError(status, code, text))
    },
  )

  it('turns an error answer into an ApiError with the problems per field', async () => {
    issue()
    const problem = { location: ['body', 'email'], message: 'Not an e-mail.', type: 'value_error' }
    server.use(
      http.get('*/api/v1/roles', () =>
        HttpResponse.json(
          { error: { code: 'validation_error', message: 'Invalid.', details: [problem] } },
          { status: 422 },
        ),
      ),
    )

    const error = await call(api.GET('/api/v1/roles')).catch((failure: unknown) => failure)

    expect(error).toBeInstanceOf(ApiError)
    expect((error as ApiError).fieldProblems).toEqual([problem])
  })

  it('does not send a request without a session', async () => {
    let reached = false
    server.use(
      http.post(`${SESSION}/refresh`, () => new HttpResponse(null, { status: 401 })),
      http.get('*/api/v1/roles', () => {
        reached = true
        return HttpResponse.json([])
      }),
    )

    await expect(call(api.GET('/api/v1/roles'))).rejects.toMatchObject({ status: 401 })
    expect(reached).toBe(false)
    expect(await session.accessToken()).toBeNull()
  })

  it('explains an answer that did not come from the API', async () => {
    issue()
    server.use(
      http.get('*/api/v1/roles', () => new HttpResponse('<h1>Bad gateway</h1>', { status: 502 })),
    )

    await expect(call(api.GET('/api/v1/roles'))).rejects.toMatchObject({
      status: 502,
      code: 'unexpected_answer',
    })
  })
})
