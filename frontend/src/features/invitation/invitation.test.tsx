import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { beforeEach, expect, it, vi } from 'vitest'
import { FakeBackend, NORDLICHT, refusal, url } from '@/test/app'
import { mockApi, server } from '@/test/server'
import { InvitationPage } from './InvitationPage'

mockApi()
beforeEach(() => window.history.replaceState(null, '', '/'))

const preview = (email: string, account_exists: boolean) =>
  http.post(url('/invitations/preview'), async ({ request }) => {
    expect(await request.json()).toEqual({ token: 'the-code' })
    expect(request.headers.get('Authorization')).toBeNull()
    return HttpResponse.json({
      organization_name: 'Nordlicht Logistics',
      email,
      role: 'dispatcher',
      expires_at: '2026-12-30T08:00:00Z',
      account_exists,
    })
  })
const accept = http.post(url('/invitations/accept'), async ({ request }) => {
  expect(await request.json()).toEqual({ token: 'the-code' })
  return HttpResponse.json({
    organization: NORDLICHT,
    membership_id: 'm-1',
    role: 'dispatcher',
    membership_status: 'active',
  })
})

function show(signedIn: boolean, ...handlers: Parameters<typeof server.use>) {
  window.history.replaceState(null, '', '/invitation#code=the-code')
  const backend = new FakeBackend([])
  backend.signedIn = signedIn
  server.use(...handlers, ...backend.handlers())
  const done = vi.fn()
  render(<InvitationPage onDone={done} />)
  return done
}

it('creates the account of somebody new and keeps the code out of the address', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  const done = show(
    false,
    preview('new@example.test', false),
    http.post(url('/invitations/register'), async ({ request }) => {
      sent.push(await request.json())
      return HttpResponse.json({ organization: NORDLICHT }, { status: 201 })
    }),
    http.post(url('/auth/session'), () =>
      HttpResponse.json({ access_token: 'h.e30.1', token_type: 'bearer', expires_in: 900 }),
    ),
  )
  expect(await screen.findByRole('heading', { name: 'Join Nordlicht Logistics' })).toBeVisible()
  expect(window.location.hash).toBe('')
  expect(screen.getByText(/new@example.test/)).toBeVisible()
  const password = screen.getByLabelText('Choose a password')
  expect(password).toHaveAttribute('minlength', '8')
  await user.type(password, 'right-and-long')
  await user.click(screen.getByRole('button', { name: 'Create account and join' }))
  await waitFor(() => expect(done).toHaveBeenCalled())
  expect(sent).toEqual([{ token: 'the-code', password: 'right-and-long' }])
})

it('joins with the account that is signed in', async () => {
  const user = userEvent.setup()
  const done = show(true, preview('kim@example.test', true), accept)
  await user.click(await screen.findByRole('button', { name: 'Join Nordlicht Logistics' }))
  await waitFor(() => expect(done).toHaveBeenCalled())
  expect(localStorage.getItem('fleetpulse.organization')).toBe(NORDLICHT.id)
})

it('signs in first when the account exists', async () => {
  const user = userEvent.setup()
  const done = show(false, preview('kim@example.test', true), accept)
  const password = await screen.findByLabelText('Password')
  await user.type(password, 'wrong')
  await user.click(screen.getByRole('button', { name: 'Sign in and join' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('password is not correct')
  await user.type(password, 'right')
  await user.click(screen.getByRole('button', { name: 'Sign in and join' }))
  await waitFor(() => expect(done).toHaveBeenCalled())
})

it('does not accept an invitation for another account', async () => {
  const user = userEvent.setup()
  show(true, preview('other@example.test', true))
  expect(await screen.findByText(/signed in as kim@example.test/)).toBeVisible()
  expect(screen.queryByRole('button', { name: /^Join/ })).not.toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Sign out and continue' }))
  expect(await screen.findByLabelText('Password')).toBeVisible()
})

it('says when an invitation is no longer good, and takes another code', async () => {
  show(
    false,
    http.post(url('/invitations/preview'), () =>
      refusal(404, 'not_found', 'The invitation is not valid.'),
    ),
  )
  expect(await screen.findByRole('alert')).toHaveTextContent('The invitation is not valid.')
  expect(screen.getByLabelText('Invitation code')).toBeVisible()
})
