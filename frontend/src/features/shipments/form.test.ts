import { describe, expect, it } from 'vitest'
import type { Shipment } from '@/api/types'
import { shipmentBody, shipmentChanges, shipmentValues } from './form'

const shipment: Shipment = {
  id: 's1',
  reference: 'FP-1',
  status: 'created',
  origin: { name: 'Berlin', latitude: 52.52, longitude: 13.405 },
  destination: { name: 'Hamburg', latitude: 53.55, longitude: 9.99 },
  expected_delivery_at: null,
  latest_delivery_at: '2026-12-26T16:00:00Z',
  created_at: '2026-12-25T08:00:00Z',
  updated_at: '2026-12-25T08:00:00Z',
}

describe('editing a shipment', () => {
  it('shows times in the organization’s zone and sends them back unchanged', () => {
    const values = shipmentValues(shipment, 'Europe/Berlin')

    expect(values.latest_delivery_at).toBe('2026-12-26T17:00')
    expect(shipmentBody(values, 'Europe/Berlin').latest_delivery_at).toBe(
      '2026-12-26T16:00:00.000Z',
    )
    expect(shipmentChanges(values, values, 'Europe/Berlin')).toEqual({})
  })

  it('sends only what changed, and a changed place as a whole', () => {
    const before = shipmentValues(shipment, 'UTC')
    const after = { ...before, 'destination.name': 'Hamburg Port', latest_delivery_at: '' }

    expect(shipmentChanges(before, after, 'UTC')).toEqual({
      destination: { name: 'Hamburg Port', latitude: 53.55, longitude: 9.99 },
      latest_delivery_at: null,
    })
  })
})
