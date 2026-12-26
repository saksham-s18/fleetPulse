import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import { member, open, pageOf, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'
import type { Geofence } from './areas'

mockApi()

const depot: Geofence = {
  id: 'g-1',
  name: 'Depot North',
  description: null,
  shape: 'circle',
  center_latitude: 53.55,
  center_longitude: 9.99,
  radius_meters: 400,
  vertices: null,
  vehicle_id: null,
  dwell_seconds: 0,
  notify_on_enter: true,
  notify_on_exit: false,
  is_active: true,
  created_at: '2026-12-01T08:00:00Z',
  updated_at: '2026-12-02T08:00:00Z',
  deactivated_at: null,
}
const yard: Geofence = {
  ...depot,
  id: 'g-2',
  name: 'Yard',
  shape: 'polygon',
  center_latitude: null,
  center_longitude: null,
  radius_meters: null,
  vertices: [
    { latitude: 53.5, longitude: 9.9 },
    { latitude: 53.5, longitude: 10 },
    { latitude: 53.6, longitude: 10 },
  ],
  notify_on_enter: false,
  is_active: false,
}

const fleet = [
  http.get(url('/vehicles'), () => HttpResponse.json(pageOf([]))),
  http.get(url('/locations'), () =>
    HttpResponse.json({ items: [], total: 0, page: 1, page_size: 100, total_pages: 0 }),
  ),
]
const one = http.get(url('/geofences/:id'), () => HttpResponse.json(depot))

it('lists the geofences with what they apply to and whom they tell', async () => {
  open(
    '/geofences',
    member('fleet_manager'),
    ...fleet,
    http.get(url('/geofences'), () => HttpResponse.json(pageOf([depot, yard]))),
  )
  const row = (name: string) => within(screen.getByRole('row', { name: new RegExp(name) }))
  expect(await screen.findByRole('link', { name: 'Depot North' })).toBeVisible()
  expect(row('Depot North').getByText('Circle, radius 400 m')).toBeVisible()
  expect(row('Depot North').getByText('On entry')).toBeVisible()
  expect(row('Depot North').getByText('Active')).toBeVisible()
  expect(row('Yard').getByText('Outline with 3 corners')).toBeVisible()
  expect(row('Yard').getByText('Paused')).toBeVisible()
  expect(screen.getByRole('link', { name: 'New geofence' })).toHaveAttribute(
    'href',
    '/geofences/new',
  )
})

it('offers no changes to somebody who may only look', async () => {
  open(
    '/geofences/g-1',
    member('analyst'),
    ...fleet,
    one,
    http.get(url('/geofences/:id/vehicles'), () => HttpResponse.json(pageOf([]))),
    http.get(url('/alerts'), () => HttpResponse.json(pageOf([]))),
  )
  expect(await screen.findByRole('heading', { name: 'Depot North' })).toBeVisible()
  expect(screen.queryByRole('link', { name: 'Edit' })).not.toBeInTheDocument()
  expect(screen.queryByRole('button', { name: 'Delete' })).not.toBeInTheDocument()
})

it('creates an outline from its corners and says when it is not one yet', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  const router = open(
    '/geofences/new',
    member('fleet_manager'),
    ...fleet,
    http.post(url('/geofences'), async ({ request }) => {
      expect(request.headers.get('Idempotency-Key')).toBeTruthy()
      sent.push(await request.json())
      return HttpResponse.json({ ...yard, id: 'g-9' }, { status: 201 })
    }),
    http.get(url('/geofences/:id'), () => HttpResponse.json(yard)),
    http.get(url('/geofences/:id/vehicles'), () => HttpResponse.json(pageOf([]))),
    http.get(url('/alerts'), () => HttpResponse.json(pageOf([]))),
  )
  await user.type(await screen.findByLabelText('Name'), 'Yard')
  await user.click(screen.getByRole('radio', { name: 'Outline' }))
  await user.click(screen.getByRole('button', { name: 'Create geofence' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('at least 3 corners')
  expect(sent).toEqual([])

  const corners = [
    ['53.5', '9.9'],
    ['53.5', '10'],
    ['53.6', '10'],
  ] as const
  for (const [index, [latitude, longitude]] of corners.entries()) {
    await user.click(screen.getByRole('button', { name: 'Add corner' }))
    await user.type(screen.getByLabelText(`Corner ${index + 1}: latitude`), latitude)
    await user.type(screen.getByLabelText(`Corner ${index + 1}: longitude`), longitude)
  }
  await user.click(screen.getByRole('checkbox', { name: 'When a vehicle leaves' }))
  await user.click(screen.getByRole('button', { name: 'Create geofence' }))
  await waitFor(() => expect(router.state.location.pathname).toBe('/geofences/g-9'))
  expect(sent).toEqual([
    {
      name: 'Yard',
      shape: 'polygon',
      vertices: yard.vertices,
      vehicle_id: null,
      dwell_seconds: 0,
      notify_on_enter: false,
      notify_on_exit: true,
    },
  ])
})

it('saves only over the version that was opened', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/geofences/g-1/edit',
    member('fleet_manager'),
    ...fleet,
    one,
    http.patch(url('/geofences/:id'), async ({ request }) => {
      sent.push(await request.json())
      return refusal(409, 'stale_update', 'Someone changed this in the meantime.')
    }),
  )
  const radius = await screen.findByLabelText('Radius in metres')
  expect(radius).toHaveValue(400)
  await user.clear(radius)
  await user.type(radius, '650')
  await user.click(screen.getByRole('button', { name: 'Save geofence' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('Someone changed this')
  expect(sent).toEqual([
    expect.objectContaining({
      expected_updated_at: depot.updated_at,
      shape: 'circle',
      center_latitude: 53.55,
      radius_meters: 650,
    }),
  ])
})

it('shows who is inside and who came and went', async () => {
  const user = userEvent.setup()
  const asked: (string | null)[] = []
  open(
    '/geofences/g-1',
    member('fleet_manager'),
    ...fleet,
    one,
    http.get(url('/geofences/:id/vehicles'), ({ request }) => {
      expect(new URL(request.url).searchParams.get('state')).toBe('inside')
      return HttpResponse.json(
        pageOf([
          { vehicle_id: 'v-1', zone_state: 'inside', state_changed_at: '2026-12-25T04:00:00Z' },
        ]),
      )
    }),
    http.get(url('/vehicles/:id'), () =>
      HttpResponse.json({ id: 'v-1', registration_number: 'HH-AB 12' }),
    ),
    http.get(url('/alerts'), ({ request }) => {
      const query = new URL(request.url).searchParams
      expect(query.get('geofence_id')).toBe('g-1')
      asked.push(query.get('type'))
      return HttpResponse.json(
        pageOf([
          {
            id: 'a-1',
            type: 'GEOFENCE_ENTER',
            status: 'open',
            severity: 'info',
            vehicle_id: 'v-1',
            occurred_at: '2026-12-25T04:00:00Z',
            details: {},
          },
        ]),
      )
    }),
    http.delete(url('/geofences/:id'), () => new HttpResponse(null, { status: 204 })),
  )
  expect(await screen.findByText('Entered')).toBeVisible()
  // In both tables, which load on their own.
  await waitFor(() => expect(screen.getAllByRole('link', { name: 'HH-AB 12' })).toHaveLength(2))
  await user.selectOptions(screen.getByLabelText('Show'), 'Left')
  await waitFor(() => expect(asked.at(-1)).toBe('GEOFENCE_EXIT'))

  server.use(http.get(url('/geofences'), () => HttpResponse.json(pageOf([]))))
  await user.click(screen.getByRole('button', { name: 'Delete' }))
  await user.click(screen.getByRole('button', { name: 'Delete geofence' }))
  expect(await screen.findByText('No geofences yet')).toBeVisible()
})
