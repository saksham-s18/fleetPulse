import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import type { Schemas } from '@/api/types'
import { member, NORDLICHT, open, pageOf, refusal, url } from '@/test/app'
import { mockApi } from '@/test/server'

mockApi()

const DAY = '2026-12-01T08:00:00Z'
const person = (
  id: string,
  role: Schemas['OrganizationRole'],
  email = `${id}@example.test`,
): Schemas['MemberRead'] => ({
  id: `m-${id}`,
  user_id: id,
  email,
  role,
  status: 'active',
  account_active: true,
  last_login_at: DAY,
  joined_at: DAY,
  deactivated_at: null,
})
const people = [
  person('user-1', 'admin', 'kim@example.test'),
  person('olga', 'owner'),
  person('dora', 'dispatcher'),
]
const invited: Schemas['InvitationRead'] = {
  id: 'i-1',
  email: 'new@example.test',
  role: 'dispatcher',
  status: 'pending',
  invited_by_user_id: 'olga',
  created_at: DAY,
  expires_at: '2026-12-04T08:00:00Z',
  closed_at: null,
}

const all: Schemas['OrganizationRole'][] = [
  'owner',
  'admin',
  'fleet_manager',
  'dispatcher',
  'analyst',
]
const roles = http.get(url('/roles'), () =>
  HttpResponse.json(
    all.map((role) => ({
      role,
      permissions: [],
      manages: role === 'owner' ? all : role === 'admin' ? all.slice(2) : [],
    })),
  ),
)
const members = http.get(url('/organizations/:id/members'), () => HttpResponse.json(pageOf(people)))
const base = '/organizations/org-n'
const row = async (name: string) =>
  within(await screen.findByRole('row', { name: new RegExp(name) }))

it('offers only what the role may do to each member', async () => {
  open('/organization/members', member('admin'), roles, members)
  expect((await row('dora')).getByRole('button', { name: /Change role/ })).toBeVisible()
  expect((await row('olga')).queryByRole('button')).not.toBeInTheDocument()
  expect((await row('kim')).getByText('You')).toBeVisible()
  expect((await row('kim')).queryByRole('button')).not.toBeInTheDocument()
})

it('changes a role within what may be granted, and removes a member', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/organization/members',
    member('admin'),
    roles,
    members,
    http.patch(url(`${base}/members/:id`), async ({ params, request }) => {
      sent.push([params.id, await request.json()])
      return HttpResponse.json(people[2])
    }),
    http.delete(url(`${base}/members/:id`), ({ params }) => {
      sent.push(['removed', params.id])
      return new HttpResponse(null, { status: 204 })
    }),
  )
  await user.click((await row('dora')).getByRole('button', { name: /Change role/ }))
  const select = screen.getByLabelText('Role', { selector: 'dialog select' })
  expect(within(select).queryByRole('option', { name: 'Admin' })).not.toBeInTheDocument()
  await user.selectOptions(select, 'Fleet manager')
  await user.click(screen.getByRole('button', { name: 'Save role' }))
  await waitFor(() => expect(sent).toEqual([['m-dora', { role: 'fleet_manager' }]]))

  await user.click((await row('dora')).getByRole('button', { name: /Remove/ }))
  await user.click(screen.getByRole('button', { name: 'Remove member' }))
  await waitFor(() => expect(sent.at(-1)).toEqual(['removed', 'm-dora']))
})

it('invites somebody and shows the link once', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/organization/invitations',
    member('admin'),
    roles,
    members,
    http.get(url(`${base}/invitations`), () => HttpResponse.json(pageOf([invited]))),
    http.post(url(`${base}/invitations`), async ({ request }) => {
      expect(request.headers.get('Idempotency-Key')).toBeTruthy()
      sent.push(await request.json())
      return HttpResponse.json({ ...invited, token: 'secret-code', email_queued: false })
    }),
    http.post(url(`${base}/invitations/:id/revoke`), () => {
      sent.push('revoked')
      return HttpResponse.json({ ...invited, status: 'revoked' })
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Invite somebody' }))
  await user.type(screen.getByLabelText('E-mail'), 'new@example.test')
  await user.selectOptions(screen.getByLabelText('Role'), 'Dispatcher')
  await user.click(screen.getByRole('button', { name: 'Create invitation' }))
  expect(
    await screen.findByText(`${window.location.origin}/invitation#code=secret-code`),
  ).toBeVisible()
  expect(sent).toEqual([{ email: 'new@example.test', role: 'dispatcher', send_email: false }])
  await user.click(screen.getByRole('button', { name: 'Done' }))
  expect(screen.queryByText(/secret-code/)).not.toBeInTheDocument()

  await user.click((await row('new@example.test')).getByRole('button', { name: /Revoke/ }))
  await user.click(screen.getByRole('button', { name: 'Revoke invitation' }))
  await waitFor(() => expect(sent.at(-1)).toBe('revoked'))
})

it('changes only the settings that were changed', async () => {
  const user = userEvent.setup()
  const sent: unknown[] = []
  open(
    '/organization',
    member('admin'),
    http.patch(url(`${base}/settings`), async ({ request }) => {
      sent.push(await request.json())
      return refusal(422, 'invalid_query', 'Offline must not come before stale.')
    }),
  )
  const stale = await screen.findByLabelText('Position is stale after (seconds)')
  await user.clear(stale)
  await user.type(stale, '1200')
  await user.click(screen.getByRole('button', { name: 'Save settings' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('Offline must not')
  expect(sent).toEqual([{ gps_stale_after_seconds: 1200 }])
  // Only an owner can hand over or close the organization.
  expect(screen.queryByRole('button', { name: 'Close organization' })).not.toBeInTheDocument()
})

it('lets everybody read the settings, but not change them', async () => {
  open('/organization', member('analyst'))
  expect(await screen.findByText('Europe/Berlin')).toBeVisible()
  expect(screen.queryByRole('button', { name: /Save/ })).not.toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Leave organization' })).toBeVisible()
  expect(screen.queryByRole('link', { name: 'Activity' })).not.toBeInTheDocument()
})

it('hands the organization over and takes up the new role', async () => {
  const user = userEvent.setup()
  const backend = member('owner')
  const sent: unknown[] = []
  open(
    '/organization',
    backend,
    http.get(url(`${base}/members`), () =>
      HttpResponse.json(pageOf([person('user-1', 'owner', 'kim@example.test'), people[2]])),
    ),
    http.post(url(`${base}/ownership-transfer`), async ({ request }) => {
      sent.push(await request.json())
      backend.members = [{ organization: NORDLICHT, role: 'admin' }]
      return HttpResponse.json(people[2])
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Transfer ownership' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(await dialog.findByRole('radio', { name: /dora/ }))
  await user.click(dialog.getByRole('button', { name: 'Transfer ownership' }))
  await waitFor(() =>
    expect(screen.queryByRole('button', { name: 'Close organization' })).not.toBeInTheDocument(),
  )
  expect(sent).toEqual([{ membership_id: 'm-dora' }])
})

it('asks for the name before closing the organization', async () => {
  const user = userEvent.setup()
  const backend = member('owner')
  open(
    '/organization',
    backend,
    http.post(url(`${base}/close`), () => {
      backend.members = [{ organization: { ...NORDLICHT, status: 'closed' }, role: 'owner' }]
      return HttpResponse.json(NORDLICHT)
    }),
  )
  await user.click(await screen.findByRole('button', { name: 'Close organization' }))
  const dialog = within(screen.getByRole('dialog'))
  const close = dialog.getByRole('button', { name: 'Close organization' })
  await user.type(dialog.getByLabelText(/Type/), 'Nordlicht')
  await user.click(close)
  expect(await dialog.findByRole('alert')).toHaveTextContent('does not match')
  await user.type(dialog.getByLabelText(/Type/), ' Logistics')
  await user.click(close)
  expect(
    await screen.findByRole('heading', { name: 'Nordlicht Logistics is closed' }),
  ).toBeVisible()
})

it('says who did what, also when they are gone', async () => {
  const event = {
    id: 'e-1',
    action: 'member.role',
    outcome: 'success',
    actor_user_id: 'olga',
    actor_label: null,
    correlation_id: null,
    resource_type: 'membership',
    resource_id: 'm-dora',
    details: { role: 'dispatcher' },
    occurred_at: DAY,
  }
  open(
    '/organization/activity',
    member('admin'),
    members,
    http.get(url(`${base}/audit-events`), () =>
      HttpResponse.json(pageOf([event, { ...event, id: 'e-2', actor_user_id: 'gone' }])),
    ),
  )
  expect(await screen.findByText('olga@example.test')).toBeVisible()
  expect(screen.getByText('Former member')).toBeVisible()
})

it('says that a tab needs another role instead of hiding that it exists', async () => {
  open('/organization/members', member('dispatcher'))
  expect(await screen.findByRole('heading', { name: 'You cannot see this page' })).toBeVisible()
})
