import { describe, expect, it } from 'vitest'
import type { Alert } from '@/api/types'
import { createFormat } from '@/lib/format'
import { describeAlert } from './describe'

const format = createFormat({ timezone: 'Europe/Berlin', distanceUnit: 'km' })
const alert = (type: Alert['type'], details: Record<string, unknown>) => ({
  type,
  details,
  message: 'Vehicle dac58373-ef2b-0ca6-25c0-fa89faed4cbe did something',
})

describe('what an alert says', () => {
  it('uses the figures of the API, in the time zone and unit of the organization', () => {
    expect(
      describeAlert(
        alert('ROUTE_DEVIATION', { deviation_meters: 2562, route_kind: 'planned_route' }),
        format,
      ),
    ).toBe('2.6 km from the planned route.')
    expect(
      describeAlert(
        alert('SHIPMENT_DELAY', {
          deadline: '2026-12-25T04:06:44.503130+00:00',
          eta: '2026-12-25T05:06:35.139911+00:00',
          delay_seconds: 3591,
        }),
        format,
      ),
    ).toBe('Expected 25 Dec 2026, 06:06, which is 59 min after the deadline.')
    expect(
      describeAlert(
        alert('PROLONGED_STOP', {
          stopped_seconds: 1230,
          stop_started_at: '2026-12-25T03:01:00+00:00',
        }),
        format,
      ),
    ).toBe('Standing since 25 Dec 2026, 04:01, away from the destination.')
    expect(
      describeAlert(
        alert('VEHICLE_INACTIVE', { last_seen_at: '2026-12-25T03:01:00+00:00' }),
        format,
      ),
    ).toBe('Last heard from 25 Dec 2026, 04:01.')
    expect(describeAlert(alert('GEOFENCE_EXIT', { geofence_name: 'Depot' }), format)).toBe('Depot')
  })

  it('knows a deviation from the direct line from one off a planned route', () => {
    expect(
      describeAlert(
        alert('ROUTE_DEVIATION', { deviation_meters: 900, route_kind: 'straight_line' }),
        format,
      ),
    ).toBe('0.9 km from the direct line to the destination; no route is planned.')
  })

  it('falls back to the text of the API when a figure is missing', () => {
    expect(describeAlert(alert('SHIPMENT_DELAY', {}), format)).toMatch(/^Vehicle dac58373/)
  })
})
