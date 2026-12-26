import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it, vi } from 'vitest'
import { FakeBackend, NORDLICHT, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'
import { RegistrationPage } from './RegistrationPage'

mockApi()

function show(...handlers: Parameters<typeof server.use>) {
  const backend = new FakeBackend([])
  backend.signedIn = false
  server.use(...handlers, ...backend.handlers())
  const done = vi.fn()
  render(<RegistrationPage onDone={done} />)
  return done
}

async function fill(user: ReturnType<typeof userEvent.setup>) {
  await user.type(screen.getByLabelText('Name of the organization'), ' Nordlicht Logistics ')
  await user.type(screen.getByLabelText('Your e-mail'), 'kim@example.test')
  await user.type(screen.getByLabelText('Choose a password'), 'right-and-long')
  await user.click(screen.getByRole('button', { name: 'Create organization' }))
}

it('creates the organization with its owner and opens it', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  const done = show(
    http.post(url('/organizations/register'), async ({ request }) => {
      sent.push(await request.json())
      expect(request.headers.get('Authorization')).toBeNull()
      return HttpResponse.json({ organization: NORDLICHT }, { status: 201 })
    }),
    http.post(url('/auth/session'), () =>
      HttpResponse.json({ access_token: 'h.e30.1', token_type: 'bearer', expires_in: 900 }),
    ),
  )
  await fill(user)
  await waitFor(() => expect(done).toHaveBeenCalled())
  expect(sent).toEqual([
    {
      organization: { name: 'Nordlicht Logistics' },
      email: 'kim@example.test',
      password: 'right-and-long',
    },
  ])
  expect(localStorage.getItem('fleetpulse.organization')).toBe(NORDLICHT.id)
})

it('says why it did not work and keeps what was typed', async () => {
  const user = userEvent.setup()
  const done = show(
    http.post(url('/organizations/register'), () =>
      refusal(409, 'conflict', 'A user with this email already exists.'),
    ),
  )
  await fill(user)
  expect(await screen.findByRole('alert')).toHaveTextContent('already exists')
  expect(screen.getByLabelText('Your e-mail')).toHaveValue('kim@example.test')
  expect(screen.getByRole('button', { name: 'Create organization' })).toBeEnabled()
  expect(done).not.toHaveBeenCalled()
})

it('names the field that the API does not accept', async () => {
  const user = userEvent.setup()
  show(
    http.post(url('/organizations/register'), () =>
      refusal(422, 'validation_error', 'Request validation failed', [
        {
          location: ['body', 'email'],
          message: 'This is not an e-mail address',
          type: 'value_error',
        },
      ]),
    ),
  )
  await fill(user)
  expect(await screen.findByText('This is not an e-mail address')).toBeVisible()
  expect(screen.getByLabelText('Your e-mail')).toBeInvalid()
})
