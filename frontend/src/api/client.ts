import createClient from 'openapi-fetch'
import { networkError, toApiError, ApiError, readError } from './errors'
import type { paths } from './schema'
import { SessionManager } from './session'

export let session = new SessionManager()

let organization: string | null = null

/** The organization every following request acts in; the API verifies membership. */
export function selectOrganization(id: string | null) {
  organization = id
}

/** For tests: nobody is signed in and nothing is selected. */
export function resetClient() {
  session.dispose()
  session = new SessionManager()
  organization = null
}

/**
 * Sends a request as the signed-in user.
 *
 * A 401 means the token was refused before anything happened, so the request can
 * safely be repeated once with a renewed token, whatever its method.
 */
export async function authorizedFetch(request: Request): Promise<Response> {
  if (organization !== null) request.headers.set('X-Organization-ID', organization)
  const token = await session.accessToken()
  if (token === null) throw new ApiError(401, 'unauthorized', 'You are signed out.')

  const again = request.clone()
  const response = await transmit(request, token)
  if (response.status !== 401) return response
  const renewed = await session.renew(token)
  return renewed === null ? response : transmit(again, renewed)
}

async function transmit(request: Request, token: string): Promise<Response> {
  request.headers.set('Authorization', `Bearer ${token}`)
  try {
    return await fetch(request)
  } catch (error) {
    if (request.signal.aborted) throw error
    throw networkError()
  }
}

/** The typed API: paths, parameters, bodies and answers come from the backend. */
export const api = createClient<paths>({
  baseUrl: window.location.origin,
  fetch: authorizedFetch,
})

/** For what works without being signed in. */
export const publicApi = createClient<paths>({
  baseUrl: window.location.origin,
  fetch: async (request) => {
    try {
      return await fetch(request)
    } catch {
      throw networkError()
    }
  },
})

interface Answer<T> {
  data?: T
  error?: unknown
  response: Response
}

/** Unwraps an answer of `api`, throwing an `ApiError` unless it succeeded. */
export async function call<T>(request: Promise<Answer<T>>): Promise<T> {
  const { data, error, response } = await request
  if (!response.ok) throw toApiError(response, error)
  return data as T
}

/** A file from the API, with the name the API gave it. */
export async function download(path: string): Promise<{ blob: Blob; filename: string }> {
  const response = await authorizedFetch(new Request(new URL(path, window.location.origin)))
  if (!response.ok) throw await readError(response)
  const disposition = response.headers.get('Content-Disposition') ?? ''
  const filename = /filename="([^"]+)"/.exec(disposition)?.[1] ?? 'fleetpulse.csv'
  return { blob: await response.blob(), filename }
}
