import type { Alert } from '@/api/types'
import { duration, type Format } from '@/lib/format'

/**
 * What an alert says, from the figures recorded with it. The API's own message names
 * vehicles and shipments by id and times in UTC, so it is only the fallback.
 */
export function describeAlert(
  { type, details, message }: Pick<Alert, 'type' | 'details' | 'message'>,
  format: Format,
): string {
  const text = (name: string) => {
    const value = details[name]
    return typeof value === 'string' ? value : null
  }
  const amount = (name: string) => {
    const value = details[name]
    return typeof value === 'number' ? value : null
  }
  switch (type) {
    case 'ROUTE_DEVIATION': {
      const off = amount('deviation_meters')
      if (off === null) return message
      const from =
        text('route_kind') === 'straight_line'
          ? 'the direct line to the destination; no route is planned'
          : 'the planned route'
      return `${format.distanceKm(off / 1000)} from ${from}.`
    }
    case 'SHIPMENT_DELAY': {
      const eta = text('eta')
      const late = amount('delay_seconds')
      if (eta === null || late === null) return message
      return `Expected ${format.dateTime(eta)}, which is ${duration(Math.abs(late))} ${late > 0 ? 'after' : 'before'} the deadline.`
    }
    case 'PROLONGED_STOP': {
      const since = text('stop_started_at')
      return since === null
        ? message
        : `Standing since ${format.dateTime(since)}, away from the destination.`
    }
    case 'VEHICLE_INACTIVE': {
      const seen = text('last_seen_at')
      return seen === null ? message : `Last heard from ${format.dateTime(seen)}.`
    }
    case 'GEOFENCE_ENTER':
    case 'GEOFENCE_EXIT':
      return text('geofence_name') ?? message
  }
}
