import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import type { Vehicle } from '@/api/types'
import {
  FakeBackend,
  member,
  NORDLICHT,
  open,
  organization,
  pageOf,
  permissionsOf,
  refusal,
  RHINE,
  url,
} from '@/test/app'
import { mockApi, server } from '@/test/server'

mockApi()

const vehicle = (registration: string): Vehicle => ({
  id: `v-${registration}`,
  registration_number: registration,
  vehicle_type: 'truck',
  status: 'active',
  device_id: null,
  created_at: '2026-12-01T08:00:00Z',
  updated_at: '2026-12-01T08:00:00Z',
})

const vehiclesOf = (backend: FakeBackend) =>
  backend.read('/vehicles', (id) =>
    HttpResponse.json(pageOf([vehicle(id === RHINE.id ? 'K-RC 1' : 'B-NL 1')])),
  )

describe('signing in', () => {
  it('asks for credentials, says when they are wrong and then opens the page asked for', async () => {
    const user = userEvent.setup()
    const backend = member('dispatcher')
    backend.signedIn = false
    open('/vehicles', backend, vehiclesOf(backend))

    await user.type(await screen.findByLabelText('E-mail'), backend.email)
    // Nobody was signed in, so nothing has expired.
    expect(screen.queryByText(/session has ended/)).not.toBeInTheDocument()
    await user.type(screen.getByLabelText('Password'), 'wrong')
    await user.click(screen.getByRole('button', { name: 'Sign in' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('is not correct')
    expect(screen.getByLabelText('Password')).toHaveValue('')

    await user.type(screen.getByLabelText('Password'), 'right')
    await user.click(screen.getByRole('button', { name: 'Sign in' }))
    expect(await screen.findByText('B-NL 1')).toBeVisible()
  })

  it('leaves no token in the browser storage', async () => {
    const backend = member('owner')
    open('/vehicles', backend, vehiclesOf(backend))
    await screen.findByText('B-NL 1')

    const stored = JSON.stringify([Object.entries(localStorage), Object.entries(sessionStorage)])
    expect(stored).not.toContain('h.e30')
    expect(document.cookie).toBe('')
  })
})

describe('an ended session', () => {
  it('returns to the sign-in, shows nothing of before, and goes on where it was', async () => {
    const user = userEvent.setup()
    const backend = member('dispatcher')
    open('/vehicles', backend, vehiclesOf(backend))
    await screen.findByText('B-NL 1')

    backend.signedIn = false
    await user.type(screen.getByRole('searchbox'), 'B')

    expect(await screen.findByText(/Your session has ended/)).toBeVisible()
    expect(screen.queryByText('B-NL 1')).not.toBeInTheDocument()

    await user.type(screen.getByLabelText('E-mail'), backend.email)
    await user.type(screen.getByLabelText('Password'), 'right')
    await user.click(screen.getByRole('button', { name: 'Sign in' }))
    expect(await screen.findByText('B-NL 1')).toBeVisible()
  })

  it('goes unnoticed when only the short-lived token ran out', async () => {
    const user = userEvent.setup()
    const backend = member('dispatcher')
    open('/vehicles', backend, vehiclesOf(backend))
    await screen.findByText('B-NL 1')
    const before = backend.serial

    backend.validFrom = before + 1
    await user.type(screen.getByRole('searchbox'), 'B')

    await waitFor(() => expect(backend.serial).toBe(before + 1))
    expect(await screen.findByText('B-NL 1')).toBeVisible()
    expect(screen.queryByLabelText('Password')).not.toBeInTheDocument()
  })

  it('ends at once on signing out', async () => {
    const user = userEvent.setup()
    const backend = member('owner')
    open('/vehicles', backend, vehiclesOf(backend))
    await screen.findByText('B-NL 1')

    await user.click(screen.getByRole('button', { name: 'Sign out' }))

    expect(await screen.findByText('You are signed out.')).toBeVisible()
    expect(screen.queryByText('B-NL 1')).not.toBeInTheDocument()
    await waitFor(() => expect(backend.signedIn).toBe(false))
  })
})

describe('organizations', () => {
  const twice = () =>
    new FakeBackend([
      { organization: NORDLICHT, role: 'dispatcher' },
      { organization: RHINE, role: 'analyst' },
    ])

  it('lets members of several choose, with no request before that', async () => {
    const user = userEvent.setup()
    const backend = twice()
    open('/vehicles', backend, vehiclesOf(backend))

    await screen.findByRole('heading', { name: 'Choose an organization' })
    expect(backend.seen).toEqual([])
    await user.click(screen.getByRole('button', { name: /Rhine Cargo/ }))

    expect(await screen.findByText('K-RC 1')).toBeVisible()
    expect(backend.seen.map((request) => request.organization)).toEqual([RHINE.id])
  })

  it('shows nothing of the first one after changing to another', async () => {
    const user = userEvent.setup()
    sessionStorage.setItem('fleetpulse.organization', NORDLICHT.id)
    const backend = twice()
    let answerLate: () => void = () => undefined
    let slow = false
    open(
      '/vehicles',
      backend,
      backend.read('/vehicles', (id) =>
        HttpResponse.json(pageOf([vehicle(id === RHINE.id ? 'K-RC 1' : 'B-NL 1')])),
      ),
    )
    await screen.findByText('B-NL 1')

    // A search in the first organization is still on its way during the change.
    server.use(
      http.get(url('/vehicles'), async ({ request }) => {
        if (request.headers.get('X-Organization-ID') === RHINE.id) return undefined
        slow = true
        await new Promise<void>((resolve) => (answerLate = resolve))
        return HttpResponse.json(pageOf([vehicle('B-NL 2')]))
      }),
    )
    await user.type(screen.getByRole('searchbox'), 'B')
    await waitFor(() => expect(slow).toBe(true))
    await user.selectOptions(screen.getByLabelText('Organization'), RHINE.id)
    expect(await screen.findByText('K-RC 1')).toBeVisible()
    answerLate()
    await new Promise((resolve) => setTimeout(resolve, 50))

    expect(screen.queryByText(/B-NL/)).not.toBeInTheDocument()
    expect(screen.getByText('K-RC 1')).toBeVisible()
    // The role is the one held there, not the one held before.
    expect(screen.getAllByText('Analyst')[0]).toBeVisible()
  })

  it('forgets a remembered organization the person was removed from', async () => {
    sessionStorage.setItem('fleetpulse.organization', RHINE.id)
    const backend = member('dispatcher')
    open('/vehicles', backend, vehiclesOf(backend))

    expect(await screen.findByText('B-NL 1')).toBeVisible()
    expect(sessionStorage.getItem('fleetpulse.organization')).not.toBe(RHINE.id)
  })

  it('explains a suspended organization instead of failing', async () => {
    const backend = new FakeBackend([
      { organization: organization('org-d', 'Dormant Freight', 'suspended'), role: 'owner' },
    ])
    open('/vehicles', backend, vehiclesOf(backend))

    expect(
      await screen.findByRole('heading', { name: 'Dormant Freight is suspended' }),
    ).toBeVisible()
    expect(backend.seen).toEqual([])
  })

  it('explains that somebody belongs to none', async () => {
    open('/', new FakeBackend([]))
    expect(
      await screen.findByRole('heading', { name: 'You do not belong to an organization' }),
    ).toBeVisible()
  })
})

describe('roles', () => {
  it('offers actions only to those who may take them', async () => {
    const backend = member('analyst')
    open('/vehicles', backend, vehiclesOf(backend))
    await screen.findByText('B-NL 1')
    expect(screen.queryByRole('button', { name: 'Add vehicle' })).not.toBeInTheDocument()
  })

  it('offers them to a fleet manager', async () => {
    const backend = member('fleet_manager')
    open('/vehicles', backend, vehiclesOf(backend))
    expect(await screen.findByRole('button', { name: 'Add vehicle' })).toBeVisible()
  })

  it('refuses a page outside the role without asking the API for its data', async () => {
    const backend = member('analyst')
    const access = backend.access.bind(backend)
    backend.access = (id) => {
      const answer = access(id)
      return (
        answer && {
          ...answer,
          permissions: permissionsOf('analyst').filter((name) => name !== 'vehicle:read'),
        }
      )
    }
    open('/vehicles', backend, vehiclesOf(backend))

    expect(await screen.findByRole('heading', { name: 'You cannot see this page' })).toBeVisible()
    expect(
      within(screen.getByRole('navigation', { name: 'Main' })).queryByText('Vehicles'),
    ).not.toBeInTheDocument()
    expect(backend.seen).toEqual([])
  })

  it('takes the actions away when the API starts refusing them', async () => {
    const user = userEvent.setup()
    const backend = member('fleet_manager')
    open(
      '/vehicles',
      backend,
      vehiclesOf(backend),
      http.post(url('/vehicles'), () =>
        refusal(403, 'forbidden', 'You do not have permission to do this.'),
      ),
    )
    await user.click(await screen.findByRole('button', { name: 'Add vehicle' }))
    const dialog = within(screen.getByRole('dialog'))
    await user.type(dialog.getByLabelText(/Registration/), 'B-NL 9')
    await user.type(dialog.getByLabelText(/Type/), 'van')
    backend.members = [{ organization: NORDLICHT, role: 'analyst' }]
    await user.click(dialog.getByRole('button', { name: 'Add vehicle' }))

    expect(await dialog.findByText('You do not have permission to do this.')).toBeVisible()
    await user.click(dialog.getByRole('button', { name: 'Cancel' }))
    await waitFor(() =>
      expect(screen.queryByRole('button', { name: 'Add vehicle' })).not.toBeInTheDocument(),
    )
  })
})
