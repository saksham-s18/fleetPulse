import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import type { Schemas } from '@/api/types'
import { member, open, pageOf, url } from '@/test/app'
import { mockApi } from '@/test/server'

mockApi()

type Work = Schemas['FleetMaintenanceRead']

const oil: Work = {
  id: 'w-1',
  vehicle_id: 'v-1',
  vehicle: {
    id: 'v-1',
    registration_number: 'HH-AB 12',
    vehicle_type: 'truck',
    status: 'active',
  },
  title: 'Oil change',
  kind: 'service',
  status: 'scheduled',
  due: 'overdue',
  notes: null,
  scheduled_for: '2026-12-01T08:00:00Z',
  started_at: null,
  finished_at: null,
  created_at: '2026-11-01T08:00:00Z',
  updated_at: '2026-11-02T08:00:00Z',
}
const running: Work = { ...oil, status: 'in_progress', due: null, started_at: oil.scheduled_for }
const summary = http.get(url('/maintenance/summary'), () =>
  HttpResponse.json({
    overdue: 3,
    due_soon: 2,
    later: 7,
    undated: 1,
    in_progress: 4,
    due_within_days: 14,
  }),
)

function list(items: Work[], asked: URLSearchParams[] = []) {
  return http.get(url('/maintenance'), ({ request }) => {
    asked.push(new URL(request.url).searchParams)
    return HttpResponse.json(pageOf(items))
  })
}

it('shows what is overdue first and narrows the plan by it', async () => {
  const user = userEvent.setup()
  const asked: URLSearchParams[] = []
  open('/maintenance', member('fleet_manager'), summary, list([oil], asked))
  const row = within(await screen.findByRole('row', { name: /Oil change/ }))
  expect(row.getByText('HH-AB 12')).toBeVisible()
  expect(row.getByText('Overdue')).toBeVisible()
  expect(asked[0]?.getAll('status')).toEqual(['scheduled'])
  await user.click(await screen.findByRole('link', { name: /Overdue.*3/ }))
  await waitFor(() => expect(asked.at(-1)?.get('due')).toBe('overdue'))
})

it('keeps finished work as the service history, newest first', async () => {
  const asked: URLSearchParams[] = []
  open(
    '/maintenance/history',
    member('analyst'),
    summary,
    list([{ ...oil, status: 'completed', due: null, finished_at: '2026-12-02T10:00:00Z' }], asked),
  )
  const row = within(await screen.findByRole('row', { name: /Oil change/ }))
  expect(row.getByText('Completed')).toBeVisible()
  expect(asked[0]?.getAll('status')).toEqual(['completed', 'cancelled'])
  expect(asked[0]?.get('sort')).toBe('finished')
  // Reading does not include planning.
  expect(screen.queryByRole('button', { name: /Schedule/ })).not.toBeInTheDocument()
})

it('schedules work for a vehicle chosen from the fleet', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/maintenance',
    member('fleet_manager'),
    summary,
    list([oil]),
    http.get(url('/vehicles'), () => HttpResponse.json(pageOf([oil.vehicle]))),
    http.post(url('/vehicles/:id/maintenance'), async ({ params, request }) => {
      sent.push([params.id, await request.json()])
      return HttpResponse.json(oil, { status: 201 })
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Schedule maintenance' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(await dialog.findByRole('radio', { name: /HH-AB 12/ }))
  await user.type(dialog.getByLabelText('What is to be done'), 'Oil change')
  await user.selectOptions(dialog.getByLabelText('Kind'), 'Service')
  await user.click(dialog.getByRole('button', { name: 'Schedule maintenance' }))
  await waitFor(() => expect(sent).toEqual([['v-1', { title: 'Oil change', kind: 'service' }]]))
})

it('reschedules only the version that was opened', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/maintenance/record/w-1',
    member('fleet_manager'),
    http.get(url('/maintenance/:id'), () => HttpResponse.json(oil)),
    http.patch(url('/maintenance/:id'), async ({ request }) => {
      sent.push(await request.json())
      return HttpResponse.json(oil)
    }),
  )
  expect(await screen.findByRole('heading', { name: 'Oil change' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: /^Edit/ }))
  const when = screen.getByLabelText(/^When/)
  // Shown and entered in the time zone of the organization.
  expect(when).toHaveValue('2026-12-01T09:00')
  await user.clear(when)
  await user.type(when, '2026-12-20T10:30')
  await user.click(screen.getByRole('button', { name: 'Save' }))
  await waitFor(() =>
    expect(sent).toEqual([
      { scheduled_for: '2026-12-20T09:30:00.000Z', expected_updated_at: oil.updated_at },
    ]),
  )
})

it('completes work and goes on to the next one of its kind', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/maintenance/running',
    member('fleet_manager'),
    summary,
    list([running]),
    http.post(url('/maintenance/:id/complete'), async ({ request }) => {
      sent.push(await request.json())
      return HttpResponse.json({ ...running, status: 'completed' })
    }),
  )
  await user.click(await screen.findByRole('button', { name: /^Complete/ }))
  let dialog = within(screen.getByRole('dialog'))
  await user.type(dialog.getByLabelText(/Notes/), 'Filter replaced')
  await user.click(dialog.getByRole('checkbox', { name: 'Schedule the next one afterwards' }))
  await user.click(dialog.getByRole('button', { name: 'Complete maintenance' }))
  await waitFor(() => expect(sent).toEqual([{ notes: 'Filter replaced' }]))
  dialog = within(await screen.findByRole('dialog', { name: 'Maintenance for HH-AB 12' }))
  expect(dialog.getByLabelText('What is to be done')).toHaveValue('Oil change')
  expect(dialog.getByLabelText('Kind')).toHaveValue('service')
})
