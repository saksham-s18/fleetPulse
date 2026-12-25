import type { LiveLocation, Vehicle } from '@/api/types'
import type { OrganizationSettings } from '@/auth/access'
import type { Freshness } from '@/components/Status'

export interface FleetEntry {
  id: string
  registration: string
  vehicle: Vehicle | null
  location: LiveLocation | null
}

type Limits = Pick<OrganizationSettings, 'gps_stale_after_seconds' | 'device_offline_after_seconds'>

/**
 * The age of a position now. The API states it for the moment of its answer; it goes on
 * ageing here, so a position cannot stay "live" because the answers stopped coming.
 * Only differences of this computer's clock are used, never the clock itself.
 */
export function ageAt(location: LiveLocation, answeredAt: number, now: number): number {
  return location.age_seconds + Math.max(0, now - answeredAt) / 1000
}

/** The same limits the API uses for stale positions and offline devices. */
export function freshnessOf(
  location: LiveLocation | null,
  age: number | null,
  limits: Limits,
): Freshness {
  if (location === null || age === null) return 'none'
  if (age > limits.device_offline_after_seconds) return 'offline'
  if (location.is_stale || age > limits.gps_stale_after_seconds) return 'stale'
  return 'live'
}

const byRegistration = new Intl.Collator('en', { numeric: true })

export function mergeFleet(
  vehicles: readonly Vehicle[],
  locations: readonly LiveLocation[],
): FleetEntry[] {
  const known = new Map(vehicles.map((vehicle) => [vehicle.id, vehicle]))
  const positions = new Map(locations.map((location) => [location.vehicle_id, location]))
  const entries: FleetEntry[] = vehicles
    // A deactivated vehicle goes on reporting, so that it can be found.
    .filter((vehicle) => vehicle.status !== 'inactive' || positions.has(vehicle.id))
    .map((vehicle) => ({
      id: vehicle.id,
      registration: vehicle.registration_number,
      vehicle,
      location: positions.get(vehicle.id) ?? null,
    }))
  for (const location of locations) {
    if (!known.has(location.vehicle_id)) {
      entries.push({
        id: location.vehicle_id,
        registration: 'New vehicle',
        vehicle: null,
        location,
      })
    }
  }
  return entries.sort((a, b) => byRegistration.compare(a.registration, b.registration))
}

export interface FleetFilters {
  search: string
  freshness: string
  delivery: string
}

export function matchFilters(
  entry: FleetEntry,
  freshness: Freshness,
  filters: FleetFilters,
): boolean {
  if (filters.freshness && filters.freshness !== freshness) return false
  const delivering = Boolean(entry.location?.shipment_id)
  if (filters.delivery === 'yes' && !delivering) return false
  if (filters.delivery === 'no' && delivering) return false
  return entry.registration.toLowerCase().includes(filters.search.trim().toLowerCase())
}
