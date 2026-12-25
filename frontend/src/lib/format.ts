const LOCALE = 'en-GB'
const KM_PER_MILE = 1.609344
/** Shown for a figure that does not exist. Never 0: "none" and "unknown" differ. */
export const MISSING = '–'

type Maybe<T> = T | null | undefined

export interface FormatOptions {
  timezone: string
  distanceUnit: 'km' | 'mi'
}

export type Format = ReturnType<typeof createFormat>

/** Formatting in the time zone and distance unit of the organization. */
export function createFormat({ timezone, distanceUnit }: FormatOptions) {
  const instant = (options: Intl.DateTimeFormatOptions) =>
    new Intl.DateTimeFormat(LOCALE, { timeZone: timezone, ...options })
  const full = instant({ dateStyle: 'medium', timeStyle: 'short' })
  const date = instant({ dateStyle: 'medium' })
  const clock = instant({ timeStyle: 'short' })
  const short = instant({ day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })
  // Calendar days have no time zone: they are formatted as what they say.
  const calendar = new Intl.DateTimeFormat(LOCALE, { dateStyle: 'medium', timeZone: 'UTC' })
  const calendarShort = new Intl.DateTimeFormat(LOCALE, {
    day: 'numeric',
    month: 'short',
    timeZone: 'UTC',
  })

  const at = (value: Maybe<string>, as: Intl.DateTimeFormat) =>
    value == null ? MISSING : as.format(Date.parse(value))
  const kilometres = (km: number) => (distanceUnit === 'mi' ? km / KM_PER_MILE : km)

  return {
    timezone,
    distanceUnit,
    dateTime: (value: Maybe<string>) => at(value, full),
    shortDateTime: (value: Maybe<string>) => at(value, short),
    date: (value: Maybe<string>) => at(value, date),
    time: (value: Maybe<string>) => at(value, clock),
    day: (value: Maybe<string>) => at(value && `${value}T00:00:00Z`, calendar),
    shortDay: (value: Maybe<string>) => at(value && `${value}T00:00:00Z`, calendarShort),
    number: (value: Maybe<number>, digits = 0) =>
      value == null ? MISSING : decimal(value, digits),
    percent: (value: Maybe<number>) => (value == null ? MISSING : `${decimal(value * 100, 1)}%`),
    distanceKm: (km: Maybe<number>) => {
      if (km == null) return MISSING
      const value = kilometres(km)
      return `${decimal(value, Math.abs(value) < 100 ? 1 : 0)} ${distanceUnit}`
    },
    speed: (kmh: Maybe<number>) =>
      kmh == null
        ? MISSING
        : `${decimal(kilometres(kmh), 0)} ${distanceUnit === 'mi' ? 'mph' : 'km/h'}`,
  }
}

function decimal(value: number, digits: number) {
  return new Intl.NumberFormat(LOCALE, { maximumFractionDigits: digits }).format(value)
}

/** The two largest units of a duration, e.g. `3 h 5 min`. */
export function duration(seconds: Maybe<number>): string {
  if (seconds == null) return MISSING
  const total = Math.max(0, Math.round(seconds))
  if (total < 60) return `${total} s`
  const units: [string, number][] = [
    ['d', Math.floor(total / 86_400)],
    ['h', Math.floor((total % 86_400) / 3600)],
    ['min', Math.floor((total % 3600) / 60)],
  ]
  const first = units.findIndex(([, amount]) => amount > 0)
  return units
    .slice(first, first + 2)
    .filter(([, amount]) => amount > 0)
    .map(([unit, amount]) => `${amount} ${unit}`)
    .join(' ')
}

/** `1 vehicle`, `2 vehicles`. */
export function counted(count: number, one: string, many: string): string {
  return `${count.toLocaleString(LOCALE)} ${count === 1 ? one : many}`
}

/** `severely_delayed` → `Severely delayed`. */
export function humanize(identifier: string): string {
  const words = identifier.replaceAll(/[_.]/g, ' ').toLowerCase()
  return words.charAt(0).toUpperCase() + words.slice(1)
}
