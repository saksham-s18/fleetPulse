import type { Rate, Schemas } from '@/api/types'

type Change = Schemas['Change']

/** A figure against the same one of the period before, as the overview states it. */
export function changeOf(current: number | null, previous: number | null | undefined): Change {
  const before = previous ?? null
  const change = current === null || before === null ? null : current - before
  return {
    current,
    previous: before,
    change,
    change_ratio: change === null || !before ? null : change / before,
  }
}

export function rateChange(current: Rate, previous: Rate | undefined): Change {
  return changeOf(current.value, previous?.value)
}
