/** One problem the API found in a request: `location` is e.g. `["body", "email"]`. */
export interface FieldProblem {
  location: string[]
  message: string
  type: string
}

/** Any failed API call: an error answer, or none at all (`code: "network"`). */
export class ApiError extends Error {
  override readonly name = 'ApiError'

  constructor(
    /** 0 when there was no answer. */
    readonly status: number,
    readonly code: string,
    message: string,
    readonly details: unknown = null,
    /** Seconds after which the API asks to try again. */
    readonly retryAfter: number | null = null,
  ) {
    super(message)
  }

  /** Problems by field name, for showing next to the inputs of a form. */
  get fieldProblems(): FieldProblem[] {
    if (this.code !== 'validation_error' || !Array.isArray(this.details)) return []
    return this.details.filter(isFieldProblem)
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function isFieldProblem(value: unknown): value is FieldProblem {
  return isRecord(value) && Array.isArray(value.location) && typeof value.message === 'string'
}

export function networkError(): ApiError {
  return new ApiError(0, 'network', 'FleetPulse cannot be reached. Check your connection.')
}

/** When the fault is ours: under which name support finds the request in the logs. */
function reference(response: Response): string {
  const id = response.headers.get('X-Correlation-ID')
  return response.status >= 500 && id ? ` Reference for support: ${id}` : ''
}

/** Reads the API's error envelope; a proxy in between may answer without one. */
export function toApiError(response: Response, body: unknown): ApiError {
  const retry = Number(response.headers.get('Retry-After'))
  const retryAfter = response.headers.has('Retry-After') && Number.isFinite(retry) ? retry : null
  const error = isRecord(body) && isRecord(body.error) ? body.error : null
  if (error && typeof error.code === 'string' && typeof error.message === 'string') {
    const message = error.message + reference(response)
    return new ApiError(response.status, error.code, message, error.details, retryAfter)
  }
  return new ApiError(
    response.status,
    'unexpected_answer',
    response.status >= 500
      ? 'FleetPulse is temporarily unavailable. Try again shortly.'
      : `The request failed (${response.status}).`,
    null,
    retryAfter,
  )
}

export async function readError(response: Response): Promise<ApiError> {
  const body: unknown = await response.json().catch(() => null)
  return toApiError(response, body)
}
