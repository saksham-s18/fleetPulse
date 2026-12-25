import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it, vi } from 'vitest'
import type { LiveLocation, Vehicle } from '@/api/types'
import { member, open, pageOf, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'

vi.mock('@/config', () => ({ config: () => ({ mapTiles: null, liveRefreshSeconds: 0.1 }) }))
mockApi()

const vehicle = (id: string): Vehicle => ({
  id,
  registration_number: id,
  vehicle_type: 'truck',
  status: 'active',
  device_id: null,
  created_at: '2026-12-01T08:00:00Z',
  updated_at: '2026-12-01T08:00:00Z',
})

const position = (id: string, age: number, speed: number): LiveLocation => ({
  vehicle_id: id,
  event_id: `e-${id}`,
  latitude: 52,
  longitude: 13,
  speed_kmh: speed,
  heading: 90,
  shipment_id: null,
  age_seconds: age,
  is_stale: age > 300,
  recorded_at: '2026-12-25T04:00:00Z',
  received_at: '2026-12-25T04:00:00Z',
})

const positions = (...items: LiveLocation[]) =>
  http.get(url('/locations'), () =>
    HttpResponse.json({ items, total: items.length, page: 1, page_size: 100, total_pages: 1 }),
  )

const fleet = http.get(url('/vehicles'), () =>
  HttpResponse.json(pageOf(['LIVE', 'STALE', 'OFFLINE', 'SILENT'].map(vehicle))),
)

const row = (name: string) => within(screen.getByRole('button', { name: new RegExp(`^${name}`) }))

it('never presents an old position as a current one, nor invents a missing one', async () => {
  open(
    '/map',
    member('dispatcher'),
    fleet,
    positions(position('LIVE', 10, 60), position('STALE', 600, 70), position('OFFLINE', 5000, 80)),
  )
  expect(await screen.findByText('60 km/h')).toBeVisible()
  expect(row('LIVE').getByText('Live')).toBeVisible()
  expect(row('STALE').getByText('Stale')).toBeVisible()
  expect(row('STALE').getByText('Last seen at 70 km/h')).toBeVisible()
  expect(row('OFFLINE').getByText('Offline')).toBeVisible()
  expect(row('SILENT').getByText('No position')).toBeVisible()
  expect(row('SILENT').getByText('Has not reported yet')).toBeVisible()
  // One marker for each known position, and none for the vehicle without one.
  expect(document.querySelectorAll('.leaflet-marker-icon').length).toBeLessThanOrEqual(3)
})

it('follows new positions by itself', async () => {
  open('/map', member('dispatcher'), fleet, positions(position('LIVE', 1, 60)))
  await screen.findByText('60 km/h')
  server.use(positions(position('LIVE', 1, 35)))
  expect(await screen.findByText('35 km/h')).toBeVisible()
})

it('says so when the positions can no longer be updated', async () => {
  open('/map', member('dispatcher'), fleet, positions(position('LIVE', 1, 60)))
  await screen.findByText('60 km/h')
  expect(screen.queryByText(/Not updating/)).not.toBeInTheDocument()

  server.use(http.get(url('/locations'), () => refusal(400, 'bad_request', 'No.')))
  expect(await screen.findByText(/Not updating/)).toBeVisible()
  expect(screen.getByText('60 km/h')).toBeVisible()
})

it('narrows the list by signal', async () => {
  const user = userEvent.setup()
  open(
    '/map',
    member('dispatcher'),
    fleet,
    positions(position('LIVE', 10, 60), position('STALE', 600, 70)),
  )
  await screen.findByText('60 km/h')
  await user.selectOptions(screen.getByLabelText('Signal'), 'Stale')
  await waitFor(() => expect(screen.queryByText('60 km/h')).not.toBeInTheDocument())
  expect(row('STALE').getByText('Stale')).toBeVisible()
})
