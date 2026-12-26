import type { Schemas } from '@/api/types'
import { duration, type Format } from '@/lib/format'

type Event = Schemas['IntelligenceEventRead']

const TITLES: Record<string, string> = {
  'shipment.eta.updated': 'Expected arrival changed',
  'shipment.at_risk': 'At risk of being late',
  'shipment.delayed': 'Delayed',
  'shipment.severely_delayed': 'Severely delayed',
  'shipment.delay_recovered': 'Back on time',
  'shipment.delivered': 'Delivered',
  'vehicle.route_deviation': 'Left the planned route',
  'vehicle.route_rejoined': 'Back on the planned route',
  'vehicle.trip_started': 'Trip started',
  'vehicle.trip_completed': 'Trip ended',
  'vehicle.stop_started': 'Stopped',
  'vehicle.prolonged_stop': 'Standing for a long time',
  'vehicle.stop_completed': 'Moving again',
  'vehicle.inactive': 'Vehicle went silent',
  'vehicle.geofence_entered': 'Entered a geofence',
  'vehicle.geofence_left': 'Left a geofence',
}

export function eventTitle(type: string): string {
  return TITLES[type] ?? type.replaceAll(/[._]/g, ' ')
}

/** What the event adds to its title, from the figures the API recorded with it. */
export function eventDetail({ payload }: Event, format: Format): string {
  const text = (name: string) => {
    const value = payload[name]
    return typeof value === 'string' ? value : null
  }
  const amount = (name: string) => {
    const value = payload[name]
    return typeof value === 'number' ? value : null
  }
  const parts: string[] = []
  const area = text('geofence_name')
  if (area) parts.push(area)
  const eta = text('eta')
  if (eta) parts.push(`Arrival expected ${format.dateTime(eta)}`)
  const delay = amount('delay_seconds')
  if (delay !== null && delay > 0) parts.push(`${duration(delay)} late`)
  const stood = amount('stopped_seconds') ?? amount('duration_seconds')
  if (stood !== null) parts.push(`After ${duration(stood)}`)
  const off = amount('deviation_meters')
  if (off !== null) parts.push(`${format.distanceKm(off / 1000)} from the route`)
  const travelled = amount('distance_meters')
  if (travelled !== null) parts.push(format.distanceKm(travelled / 1000))
  return parts.join('. ')
}
