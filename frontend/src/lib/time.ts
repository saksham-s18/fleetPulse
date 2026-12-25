/** Wall-clock fields of an instant in a time zone. */
function wallClock(instant: number, timeZone: string): Record<string, string> {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone,
    hourCycle: 'h23',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  }).formatToParts(instant)
  return Object.fromEntries(parts.map((part) => [part.type, part.value]))
}

/** The value of a `datetime-local` input that shows `iso` in `timeZone`. */
export function toZonedInput(iso: string, timeZone: string): string {
  const at = wallClock(Date.parse(iso), timeZone)
  return `${at.year}-${at.month}-${at.day}T${at.hour}:${at.minute}`
}

function offset(instant: number, timeZone: string): number {
  const local = Date.parse(`${toZonedInput(new Date(instant).toISOString(), timeZone)}Z`)
  return local - Math.floor(instant / 60_000) * 60_000
}

/** The instant that a `datetime-local` input means in `timeZone`. */
export function fromZonedInput(value: string, timeZone: string): string {
  const asUtc = Date.parse(`${value}Z`)
  // The offset at a first guess may be the one from before the clocks changed.
  const guess = asUtc - offset(asUtc, timeZone)
  return new Date(asUtc - offset(guess, timeZone)).toISOString()
}

/** The calendar day, as `YYYY-MM-DD`, that it is in `timeZone`. */
export function today(timeZone: string, now: number = Date.now()): string {
  return toZonedInput(new Date(now).toISOString(), timeZone).slice(0, 10)
}

export function addDays(day: string, days: number): string {
  return new Date(Date.parse(`${day}T00:00:00Z`) + days * 86_400_000).toISOString().slice(0, 10)
}
