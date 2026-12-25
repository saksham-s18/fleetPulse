import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import { member, open, pageOf, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'

mockApi()

const none = http.get(url('/vehicles'), () => HttpResponse.json(pageOf([])))

async function addVehicle(user: ReturnType<typeof userEvent.setup>) {
  const [add] = await screen.findAllByRole('button', { name: 'Add vehicle' })
  if (!add) throw new Error('No button to add a vehicle')
  await user.click(add)
  const dialog = within(screen.getByRole('dialog'))
  await user.type(dialog.getByLabelText(/Registration/), 'B-NL 9')
  await user.type(dialog.getByLabelText(/Type/), 'van')
  await user.click(dialog.getByRole('button', { name: 'Add vehicle' }))
  return dialog
}

it('shows a problem next to the field the API names, and keeps what was typed', async () => {
  const user = userEvent.setup()
  open(
    '/vehicles',
    member('fleet_manager'),
    none,
    http.post(url('/vehicles'), () =>
      refusal(422, 'validation_error', 'Request validation failed', [
        { location: ['body', 'registration_number'], message: 'Unknown format', type: 'value' },
      ]),
    ),
  )
  const dialog = await addVehicle(user)

  await waitFor(() =>
    expect(dialog.getByLabelText(/Registration/)).toHaveAccessibleDescription(/Unknown format/),
  )
  expect(dialog.getByLabelText(/Registration/)).toBeInvalid()
  expect(dialog.getByLabelText(/Registration/)).toHaveValue('B-NL 9')
})

it('shows a conflict that is about the whole form', async () => {
  const user = userEvent.setup()
  open(
    '/vehicles',
    member('fleet_manager'),
    none,
    http.post(url('/vehicles'), () => refusal(409, 'conflict', 'B-NL 9 already exists.')),
  )
  const dialog = await addVehicle(user)
  expect(await dialog.findByRole('alert')).toHaveTextContent('B-NL 9 already exists.')
})

it('tells an empty fleet from filters that match nothing', async () => {
  const user = userEvent.setup()
  open('/vehicles', member('fleet_manager'), none)
  expect(await screen.findByText('No vehicles yet')).toBeVisible()

  await user.selectOptions(screen.getByLabelText('Status'), 'inactive')
  expect(await screen.findByText('No vehicle matches these filters')).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Clear filters' }))
  expect(await screen.findByText('No vehicles yet')).toBeVisible()
})

it('says that the list could not be read, and reads it on request', async () => {
  const user = userEvent.setup()
  open(
    '/vehicles',
    member('analyst'),
    http.get(url('/vehicles'), () => refusal(400, 'bad_request', 'This went wrong.')),
  )
  expect(await screen.findByText('This went wrong.')).toBeVisible()
  expect(screen.queryByText('No vehicles yet')).not.toBeInTheDocument()

  server.use(none)
  await user.click(screen.getByRole('button', { name: /Try again/ }))
  expect(await screen.findByText('No vehicles yet')).toBeVisible()
})

it('asks once for a search, not once per letter', async () => {
  const user = userEvent.setup()
  const searches: (string | null)[] = []
  open(
    '/vehicles',
    member('analyst'),
    http.get(url('/vehicles'), ({ request }) => {
      searches.push(new URL(request.url).searchParams.get('q'))
      return HttpResponse.json(pageOf([]))
    }),
  )
  await user.type(await screen.findByRole('searchbox'), 'B-NL')
  await waitFor(() => expect(searches).toContain('B-NL'))
  expect(searches).toEqual([null, 'B-NL'])
})
