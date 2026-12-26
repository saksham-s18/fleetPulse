import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import type { Schemas } from '@/api/types'
import { member, open, pageOf, refusal, url } from '@/test/app'
import { mockApi } from '@/test/server'

mockApi()

const DAY = '2026-12-01T08:00:00Z'
const HAMBURG = { name: 'Hamburg', latitude: 53.55, longitude: 9.99 }
const BERLIN = { name: 'Berlin', latitude: 52.52, longitude: 13.4 }

const plan: Schemas['RouteRevisionRead'] = {
  id: 'r-1-2',
  route_id: 'r-1',
  revision: 2,
  provider: 'straight_line',
  distance_m: 255_000,
  duration_s: 15_300,
  geometry: null,
  stops: [HAMBURG, BERLIN],
  created_at: DAY,
}
const route: Schemas['RouteRead'] = {
  id: 'r-1',
  name: 'North to capital',
  description: null,
  is_active: true,
  current_revision: 2,
  current: plan,
  distance_m: 255_000,
  duration_s: 15_300,
  stop_count: 2,
  created_at: DAY,
  updated_at: DAY,
}
const use: Schemas['RouteUse'] = {
  id: 'u-1',
  shipment: { id: 's-1', reference: 'NL-1', status: 'in_transit' },
  vehicle: { id: 'v-1', registration_number: 'HH-AB 12' },
  revision: 1,
  assigned_at: DAY,
  ended_at: null,
}

const fleet = [
  http.get(url('/vehicles'), () => HttpResponse.json(pageOf([]))),
  http.get(url('/locations'), () =>
    HttpResponse.json({ items: [], total: 0, page: 1, page_size: 100, total_pages: 0 }),
  ),
]
const detail = [
  http.get(url('/routes/:id'), () => HttpResponse.json(route)),
  http.get(url('/routes/:id/shipments'), () => HttpResponse.json(pageOf([use]))),
  http.get(url('/routes/:id/revisions/:revision'), ({ params }) =>
    HttpResponse.json({ ...plan, revision: Number(params.revision), distance_m: 240_000 }),
  ),
]

it('lists routes and never calls the lines between stops roads', async () => {
  open(
    '/routes',
    member('dispatcher'),
    http.get(url('/routes'), () => HttpResponse.json(pageOf([{ ...route, current: null }]))),
  )
  const row = within(await screen.findByRole('row', { name: /North to capital/ }))
  expect(row.getByText('255 km')).toBeVisible()
  expect(row.getByText('4 h 15 min')).toBeVisible()
  expect(row.getByText('2')).toBeVisible()
  expect(screen.getByText(/straight lines between the stops/i)).toBeVisible()
})

it('plans a route from its stops, in the order they are visited', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  const router = open(
    '/routes/new',
    member('fleet_manager'),
    ...fleet,
    ...detail,
    http.post(url('/routes'), async ({ request }) => {
      expect(request.headers.get('Idempotency-Key')).toBeTruthy()
      sent.push(await request.json())
      return HttpResponse.json(route, { status: 201 })
    }),
  )
  await user.type(await screen.findByLabelText('Name'), 'North to capital')
  // Written down the wrong way round, then put in order.
  for (const [index, stop] of [BERLIN, HAMBURG].entries()) {
    const name = `Stop ${index + 1}`
    await user.type(screen.getByLabelText(`${name}: name`), stop.name)
    await user.type(screen.getByLabelText(`${name}: latitude`), String(stop.latitude))
    await user.type(screen.getByLabelText(`${name}: longitude`), String(stop.longitude))
  }
  await user.click(screen.getByRole('button', { name: 'Move Stop 2 up' }))
  expect(screen.getByLabelText('Stop 1: name')).toHaveValue('Hamburg')
  expect(screen.getByText('255 km')).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Create route' }))
  await waitFor(() => expect(router.state.location.pathname).toBe('/routes/r-1'))
  expect(sent).toEqual([{ name: 'North to capital', stops: [HAMBURG, BERLIN] }])
})

it('saves changed stops as a new version of the one that was opened', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/routes/r-1/edit',
    member('fleet_manager'),
    ...fleet,
    ...detail,
    http.post(url('/routes/:id/revisions'), async ({ request }) => {
      sent.push(await request.json())
      return refusal(409, 'stale_update', 'Someone changed this in the meantime.')
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Add stop' }))
  await user.type(screen.getByLabelText('Stop 3: latitude'), '51.3')
  await user.type(screen.getByLabelText('Stop 3: longitude'), '12.4')
  await user.click(screen.getByRole('button', { name: 'Save as version 3' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('Someone changed this')
  expect(sent).toEqual([
    {
      based_on_revision: 2,
      stops: [HAMBURG, BERLIN, { latitude: 51.3, longitude: 12.4 }],
    },
  ])
})

it('warns before an imported path is replaced by straight lines', async () => {
  open(
    '/routes/r-1/edit',
    member('fleet_manager'),
    ...fleet,
    http.get(url('/routes/:id'), () =>
      HttpResponse.json({
        ...route,
        current: {
          ...plan,
          provider: 'supplied',
          geometry: [
            [53.55, 9.99],
            [53, 11],
            [52.52, 13.4],
          ],
        },
      }),
    ),
  )
  expect(await screen.findByText(/detailed path/)).toBeVisible()
})

it('shows earlier versions, and the journey a shipment really made', async () => {
  const user = userEvent.setup()
  open(
    '/routes/r-1',
    member('dispatcher'),
    ...detail,
    http.get(url('/shipments/:id/locations/history'), () =>
      HttpResponse.json(
        pageOf([
          { latitude: 53.55, longitude: 9.99 },
          { latitude: 53, longitude: 11 },
        ]),
      ),
    ),
  )
  expect(await screen.findByRole('link', { name: 'NL-1' })).toHaveAttribute(
    'href',
    '/shipments/s-1',
  )
  await user.selectOptions(screen.getByLabelText('Version'), '1')
  expect(await screen.findByText('240 km')).toBeVisible()
  await user.click(screen.getByRole('button', { name: /Compare/ }))
  expect(await screen.findByText('Travelled by NL-1')).toBeVisible()
})

it('gives the route to a shipment', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/routes/r-1',
    member('dispatcher'),
    ...detail,
    http.get(url('/shipments'), () =>
      HttpResponse.json(
        pageOf([
          {
            id: 's-2',
            reference: 'NL-2',
            status: 'created',
            origin: { name: 'Hamburg' },
            destination: { name: 'Berlin' },
          },
        ]),
      ),
    ),
    http.put(url('/shipments/:id/route'), async ({ params, request }) => {
      sent.push([params.id, await request.json()])
      return HttpResponse.json({ route_name: route.name })
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Use for a shipment' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(await dialog.findByRole('radio', { name: /NL-2/ }))
  await user.click(dialog.getByRole('button', { name: 'Use this route' }))
  await waitFor(() => expect(sent).toEqual([['s-2', { route_id: 'r-1' }]]))
})

it('keeps a route that shipments have used, and says why', async () => {
  const user = userEvent.setup()
  open(
    '/routes/r-1',
    member('fleet_manager'),
    ...detail,
    http.delete(url('/routes/:id'), () =>
      refusal(409, 'conflict', 'The route was used by a shipment.'),
    ),
  )
  await user.click(await screen.findByRole('button', { name: 'Delete' }))
  await user.click(screen.getByRole('button', { name: 'Delete route' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('used by a shipment')
})
