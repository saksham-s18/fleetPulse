import { useAccess } from '@/auth/access'
import { useFilters } from '@/lib/hooks'
import { addDays, today } from '@/lib/time'

/** The limit of the API; see ANALYTICS_MAX_RANGE_DAYS. */
const MAX_DAYS = 366
const EARLIEST = '2000-01-01'
const INTERVALS = ['day', 'week', 'month'] as const
export type Interval = (typeof INTERVALS)[number]

export const PERIOD_FILTERS = ['days', 'from', 'to', 'interval', 'compare'] as const
type PeriodValues = Record<(typeof PERIOD_FILTERS)[number], string>

export interface Period {
  from: string
  to: string
  interval: Interval
  compare: boolean
  /** Why the API would refuse it; nothing is asked for then. */
  problem: string | null
}

function isDay(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(value) && !Number.isNaN(Date.parse(value))
}

export function resolvePeriod(values: PeriodValues, now: string): Period {
  const custom = values.days === 'custom'
  const count = Math.trunc(Number(values.days)) || 30
  const to = custom ? values.to : now
  const from = custom ? values.from : addDays(now, 1 - Math.min(MAX_DAYS, Math.max(1, count)))

  const complete = isDay(from) && isDay(to)
  const length = complete ? (Date.parse(to) - Date.parse(from)) / 86_400_000 + 1 : 0
  const problem = !complete
    ? 'Choose the first and the last day.'
    : from > to
      ? 'The first day is after the last one.'
      : to > now
        ? 'The last day is in the future.'
        : from < EARLIEST
          ? 'Days before the year 2000 are not supported.'
          : length > MAX_DAYS
            ? `Choose at most ${MAX_DAYS} days.`
            : null
  return {
    from,
    to,
    interval:
      INTERVALS.find((interval) => interval === values.interval) ??
      (length <= 31 ? 'day' : length <= 120 ? 'week' : 'month'),
    compare: values.compare === 'yes',
    problem,
  }
}

/** The period chosen in the address, in the organization's calendar. */
export function usePeriod() {
  const { settings } = useAccess()
  const { values, update } = useFilters(PERIOD_FILTERS)
  const now = today(settings.timezone)
  const period = resolvePeriod(values, now)
  const search = new URLSearchParams(
    Object.entries(values).filter(([, value]) => value !== ''),
  ).toString()
  return {
    values,
    update,
    now,
    period,
    /** For links to other figures of the same period. */
    search: search && `?${search}`,
  }
}
