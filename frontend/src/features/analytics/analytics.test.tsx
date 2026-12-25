import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { beforeEach, expect, it, vi } from 'vitest'
import type { Rate, Schemas } from '@/api/types'
import { member, open, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'

mockApi()

const saveFile = vi.hoisted(() => vi.fn())
vi.mock('@/lib/save', () => ({ saveFile }))
beforeEach(() => saveFile.mockClear())

const UNKNOWN: Rate = { value: null, numerator: 0, denominator: 0, status: 'insufficient_data' }

const activity: Schemas['FleetActivity'] = {
  active_vehicle_rate: UNKNOWN,
  utilization_rate: UNKNOWN,
  distance_km: 0,
  maintenance_completed: 0,
  operating_hours: 0,
  prolonged_stops: 0,
  stopped_hours: 0,
  stops_not_observed: 0,
  trips_completed: 0,
  trips_unfinished: 2,
  vehicles_in_service: 0,
  vehicles_unused: 0,
  vehicles_used: 0,
}

function fleet(asked: URLSearchParams[] = []) {
  return http.get(url('/analytics/fleet'), ({ request }) => {
    const query = new URL(request.url).searchParams
    asked.push(query)
    return HttpResponse.json({
      generated_at: '2026-12-25T04:00:00Z',
      cached: false,
      period: {
        first_day: query.get('from'),
        last_day: query.get('to'),
        starts_at: '2026-12-01T00:00:00Z',
        ends_at: '2026-12-25T00:00:00Z',
        timezone: 'Europe/Berlin',
        is_complete: false,
      },
      current: activity,
      previous: null,
      now: {
        as_of: '2026-12-25T04:00:00Z',
        active: 0,
        deactivated: 0,
        gps_fresh: 0,
        gps_never_reported: 0,
        gps_stale: 0,
        in_maintenance: 0,
        maintenance_due: 0,
        maintenance_overdue: 0,
        states: {},
        total: 0,
      },
      vehicles: { items: [], total: 0, page: 1, page_size: 20, pages: 0 },
    })
  })
}

it('says that there is not enough data instead of showing zero percent', async () => {
  open('/analytics/fleet', member('analyst'), fleet())
  expect((await screen.findAllByText('Not enough data')).length).toBeGreaterThan(0)
  expect(screen.queryByText('0%')).not.toBeInTheDocument()
})

it('says how final the figures are and what is missing from them', async () => {
  open('/analytics/fleet', member('analyst'), fleet())
  expect(await screen.findByText(/The last day is not over yet/)).toBeVisible()
  expect(screen.getByText(/2 trips are still under way or their end was not/)).toBeVisible()
})

it('asks for the chosen days, and not at all while they make no sense', async () => {
  const asked: URLSearchParams[] = []
  open(
    '/analytics/fleet?days=custom&from=2026-11-01&to=2026-11-30',
    member('analyst'),
    fleet(asked),
  )
  await screen.findByText(/1 Nov 2026 to 30 Nov 2026/)
  expect(asked.map((query) => [query.get('from'), query.get('to')])).toEqual([
    ['2026-11-01', '2026-11-30'],
  ])

  const user = userEvent.setup()
  await user.clear(screen.getByLabelText('First day'))
  await user.type(screen.getByLabelText('First day'), '2026-12-05')
  expect(await screen.findByRole('alert')).toBeVisible()
  expect(asked.filter((query) => query.get('from') === '2026-12-05')).toEqual([])
})

it('downloads the days and filters that are on screen, under the name the API gives', async () => {
  const user = userEvent.setup()
  let exported: URL | undefined
  open(
    '/analytics/fleet?days=custom&from=2026-11-01&to=2026-11-30&vehicle_status=active',
    member('analyst'),
    fleet(),
    http.get(url('/analytics/exports/fleet_utilization'), ({ request }) => {
      exported = new URL(request.url)
      return new HttpResponse('vehicle\r\n', {
        headers: {
          'Content-Type': 'text/csv',
          'Content-Disposition': 'attachment; filename="fleet_2026-11.csv"',
        },
      })
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Fleet utilization as CSV' }))

  await waitFor(() => expect(saveFile).toHaveBeenCalledWith(expect.anything(), 'fleet_2026-11.csv'))
  expect(Object.fromEntries(exported?.searchParams ?? [])).toEqual({
    from: '2026-11-01',
    to: '2026-11-30',
    vehicle_status: 'active',
  })
})

it('passes on why an export was refused', async () => {
  const user = userEvent.setup()
  open('/analytics/fleet', member('analyst'), fleet())
  server.use(
    http.get(url('/analytics/exports/fleet_utilization'), () =>
      refusal(422, 'too_many_rows', 'The export would have more than 50000 rows.'),
    ),
  )
  await user.click(await screen.findByRole('button', { name: 'Fleet utilization as CSV' }))
  expect(await screen.findByText('The export would have more than 50000 rows.')).toBeVisible()
  expect(saveFile).not.toHaveBeenCalled()
})
