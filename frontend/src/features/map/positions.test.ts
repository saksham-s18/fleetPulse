import { describe, expect, it } from 'vitest'
import type { LiveLocation, Vehicle } from '@/api/types'
import { ageAt, freshnessOf, matchFilters, mergeFleet } from './positions'

const limits = { gps_stale_after_seconds: 300, device_offline_after_seconds: 900 }

function location(changes: Partial<LiveLocation> = {}): LiveLocation {
  return {
    vehicle_id: 'v1',
    event_id: 'e1',
    latitude: 52.5,
    longitude: 13.4,
    speed_kmh: 40,
    recorded_at: '2026-12-25T10:00:00Z',
    received_at: '2026-12-25T10:00:01Z',
    is_stale: false,
    age_seconds: 10,
    ...changes,
  }
}

function vehicle(id: string, registration: string, status: Vehicle['status'] = 'active') {
  return { id, registration_number: registration, status, vehicle_type: 'van' } as Vehicle
}

describe('how current a position is', () => {
  it('follows the limits of the organization', () => {
    expect(freshnessOf(location(), 10, limits)).toBe('live')
    expect(freshnessOf(location({ is_stale: true }), 301, limits)).toBe('stale')
    expect(freshnessOf(location({ is_stale: true }), 901, limits)).toBe('offline')
    expect(freshnessOf(null, null, limits)).toBe('none')
  })

  it('goes on ageing while no new answer arrives', () => {
    const received = 1_000_000
    const age = ageAt(location({ age_seconds: 200 }), received, received + 120_000)

    expect(age).toBe(320)
    // The answer said "not stale", but that was two minutes ago.
    expect(freshnessOf(location(), age, limits)).toBe('stale')
  })

  it('believes the API when it calls a position stale', () => {
    expect(freshnessOf(location({ is_stale: true }), 10, limits)).toBe('stale')
  })
})

describe('the fleet on the map', () => {
  const vehicles = [
    vehicle('v2', 'B-FP 20'),
    vehicle('v1', 'B-FP 3'),
    vehicle('v3', 'B-FP 1', 'inactive'),
  ]

  it('keeps vehicles in service even without a position', () => {
    const fleet = mergeFleet(vehicles, [location()])

    expect(fleet.map((entry) => entry.registration)).toEqual(['B-FP 3', 'B-FP 20'])
    expect(fleet[1]?.location).toBeNull()
  })

  it('shows a deactivated vehicle that has a position: it may be parked, or stolen', () => {
    const fleet = mergeFleet(vehicles, [location({ vehicle_id: 'v3' })])

    expect(fleet[0]).toMatchObject({ registration: 'B-FP 1', vehicle: { status: 'inactive' } })
  })

  it('shows a position whose vehicle is not in the directory yet', () => {
    const fleet = mergeFleet([], [location({ vehicle_id: 'new' })])

    expect(fleet).toMatchObject([{ id: 'new', registration: 'New vehicle' }])
  })

  it('can be narrowed down', () => {
    const fleet = mergeFleet(vehicles, [location({ shipment_id: 's1' })])
    const pick = (filters: Partial<Parameters<typeof matchFilters>[2]>) =>
      fleet
        .filter((entry) =>
          matchFilters(entry, entry.location ? 'live' : 'none', {
            search: '',
            freshness: '',
            delivery: '',
            ...filters,
          }),
        )
        .map((entry) => entry.id)

    expect(pick({ search: 'fp 20' })).toEqual(['v2'])
    expect(pick({ freshness: 'none' })).toEqual(['v2'])
    expect(pick({ delivery: 'yes' })).toEqual(['v1'])
  })
})
