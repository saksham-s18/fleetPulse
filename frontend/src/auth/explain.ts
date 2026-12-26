import { ApiError } from '@/api/errors'
import { duration } from '@/lib/format'

/** The API enforces its own minimum, which is 12 unless an installation changes it. */
export const NEW_PASSWORD = {
  hint: 'At least 12 characters',
  minLength: 8,
  maxLength: 128,
} as const

/** Why signing in did not work. */
export function explainSignIn(error: unknown): string {
  if (!(error instanceof ApiError)) return 'Something went wrong. Try again.'
  if (error.status === 401) return 'The e-mail or password is not correct.'
  if (error.status === 429) {
    const wait = error.retryAfter === null ? 'later' : `in ${duration(error.retryAfter)}`
    return `Too many attempts. Try again ${wait}.`
  }
  if (error.code === 'validation_error')
    return error.fieldProblems[0]?.message ?? 'Check your e-mail address.'
  return error.message
}
