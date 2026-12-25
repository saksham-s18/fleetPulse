import type { Schemas } from '@/api/types'
import { duration } from '@/lib/format'

const ETA_BASIS: Record<Schemas['EtaBasis'], string | null> = {
  arrived: 'The vehicle is at the destination.',
  blended: 'From its speed so far and the planned speed.',
  observed_speed: 'From its speed so far.',
  planned_speed: 'From the planned speed; its own is not known yet.',
  default_speed: 'From an assumed speed; neither its own nor a planned one is known.',
  planned_schedule: 'From the planned duration only; the vehicle reports no position.',
  none: null,
}

/** Reasons that change how far an estimate can be trusted, in the words of a dispatcher. */
const CAVEATS: Record<string, string> = {
  no_gps: 'The vehicle reports no position.',
  gps_stale: 'The last position is too old for an estimate.',
  gps_aging: 'The last position is some time ago; the vehicle is assumed to be still there.',
  straight_line_route: 'No route is planned, so the distance is estimated from a straight line.',
  few_speed_samples: 'Only few speeds were measured so far.',
  vehicle_stopped: 'The vehicle is standing; it is assumed to leave now.',
  low_confidence: 'The arrival time is uncertain.',
  early_arrival: 'It would arrive before the delivery window opens.',
  insufficient_telemetry: 'The vehicle’s position is missing or out of date.',
}

function codes(explanation: Record<string, unknown>, list: 'factors' | 'reasons'): string[] {
  const items = explanation[list]
  if (!Array.isArray(items)) return []
  return items.flatMap((item: unknown) =>
    typeof item === 'object' && item !== null && 'code' in item && typeof item.code === 'string'
      ? [item.code]
      : [],
  )
}

export function explainEta(eta: Schemas['EtaRead'], delay: Schemas['DelayRead']): string[] {
  const known = [...codes(eta.explanation, 'factors'), ...codes(delay.explanation, 'reasons')]
    .map((code) => CAVEATS[code])
    .filter((text) => text !== undefined)
  return [...new Set([ETA_BASIS[eta.basis], ...known])].filter((text) => text !== null)
}

/** How the expected (or actual) arrival compares with the deadline. */
export function lateness(seconds: number | null): string | null {
  if (seconds === null) return null
  if (Math.abs(seconds) < 60) return 'At the deadline'
  return seconds > 0
    ? `${duration(seconds)} after the deadline`
    : `${duration(-seconds)} before the deadline`
}
