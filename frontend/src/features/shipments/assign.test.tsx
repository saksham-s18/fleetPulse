import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import type { Assignment, Driver, Shipment, Vehicle } from '@/api/types'
import { render } from '@testing-library/react'
import { AccessContext, type Access } from '@/auth/access'
import { QueryClientProvider } from '@tanstack/react-query'
import { createQueryClient } from '@/api/queries'
import { ToastProvider } from '@/components/toast'
import { FakeBackend, pageOf, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'
import { AssignDialog } from './dialogs'

mockApi()

const vehicles = ['FREE', 'BUSY'].map((name) => ({
  id: `v-${name}`,
  registration_number: name,
  vehicle_type: 'truck',
  status: 'active',
})) as Vehicle[]

const drivers = [
  { id: 'd-free', full_name: 'Ida Free', license_status: 'valid', availability: 'available' },
  { id: 'd-busy', full_name: 'Jonas Busy', license_status: 'valid', availability: 'available' },
  { id: 'd-old', full_name: 'Mila Old', license_status: 'expired', availability: 'available' },
] as Driver[]

const active = {
  vehicle_id: 'v-BUSY',
  driver_id: 'd-busy',
  shipment: { id: 's-1', reference: 'NL-1' },
} as Assignment

function show(answer: () => Response) {
  server.use(
    ...new FakeBackend([]).handlers(),
    http.get(url('/vehicles'), () => HttpResponse.json(pageOf(vehicles))),
    http.get(url('/drivers'), () => HttpResponse.json(pageOf(drivers))),
    http.get(url('/assignments'), ({ request }) => {
      expect(new URL(request.url).searchParams.get('active')).toBe('true')
      return HttpResponse.json(pageOf([active]))
    }),
    http.post(url('/assignments'), answer),
  )
  render(
    <AccessContext value={{ can: () => true } as unknown as Access}>
      <QueryClientProvider client={createQueryClient()}>
        <ToastProvider>
          <AssignDialog
            shipment={{ id: 's-2', reference: 'NL-2' } as Shipment}
            onClose={() => undefined}
          />
        </ToastProvider>
      </QueryClientProvider>
    </AccessContext>,
  )
}

it('says who is under way, and does not offer them or an expired licence', async () => {
  show(() => refusal(500, 'unexpected', 'Not asked for.'))
  expect(await screen.findByRole('radio', { name: /^BUSY.*on NL-1/ })).toBeDisabled()
  expect(await screen.findByRole('radio', { name: /^Jonas Busy.*on NL-1/ })).toBeDisabled()
  expect(screen.getByRole('radio', { name: /^Mila Old.*licence expired/ })).toBeDisabled()
  expect(screen.getByRole('radio', { name: /^FREE/ })).toBeEnabled()
  expect(screen.getByRole('radio', { name: /^Ida Free/ })).toBeEnabled()
})

it('shows the refusal when somebody else was faster', async () => {
  const user = userEvent.setup()
  show(() => refusal(409, 'conflict', 'The vehicle already has an active assignment.'))
  await user.click(await screen.findByRole('radio', { name: /^FREE/ }))
  await user.click(await screen.findByRole('radio', { name: /^Ida Free/ }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(dialog.getByRole('button', { name: 'Assign shipment' }))
  await waitFor(() =>
    expect(dialog.getByRole('alert')).toHaveTextContent('already has an active assignment'),
  )
})
