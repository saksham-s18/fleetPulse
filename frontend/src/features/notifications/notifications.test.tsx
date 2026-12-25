import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { expect, it } from 'vitest'
import type { Notification, Schemas } from '@/api/types'
import { member, open, pageOf, refusal, url } from '@/test/app'
import { mockApi } from '@/test/server'

mockApi()

const notification = (id: string, title: string): Notification => ({
  id,
  title,
  body: 'Text',
  category: 'shipment',
  event_type: 'shipment.delayed',
  severity: 'warning',
  subject: { shipment_id: 's-1' },
  occurred_at: '2026-12-24T08:00:00Z',
  created_at: `2026-12-24T08:00:0${id}Z`,
  read_at: null,
})

function inbox() {
  const items = [notification('2', 'Second'), notification('1', 'First')]
  const requests: unknown[] = []
  const read = () => items.filter((item) => item.read_at !== null).length
  return {
    items,
    requests,
    handlers: [
      http.get(url('/notifications'), () => HttpResponse.json(pageOf(items))),
      http.get(url('/notifications/unread-count'), () =>
        HttpResponse.json({ unread: items.length - read() }),
      ),
      http.post(url('/notifications/read-all'), async ({ request }) => {
        requests.push(await request.json())
        const updated = items.length - read()
        for (const item of items) item.read_at = '2026-12-24T09:00:00Z'
        return HttpResponse.json({ updated })
      }),
      http.post(url('/notifications/:id/read'), ({ params }) => {
        const item = items.find((candidate) => candidate.id === params.id)
        if (!item) return refusal(404, 'not_found', 'Not found.')
        item.read_at = '2026-12-24T09:00:00Z'
        return HttpResponse.json(item)
      }),
    ],
  }
}

const unread = () =>
  within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', { name: /Notific/ })

it('marks one as read and lowers the count in the menu', async () => {
  const user = userEvent.setup()
  const { handlers } = inbox()
  open('/notifications', member('dispatcher'), ...handlers)
  await waitFor(() => expect(unread()).toHaveTextContent('2 unread'))

  await user.click(await screen.findByRole('button', { name: 'Mark as read: First' }))

  expect(await screen.findByRole('button', { name: 'Mark as unread: First' })).toBeVisible()
  await waitFor(() => expect(unread()).toHaveTextContent('1 unread'))
})

it('marks all up to the newest one shown, so a later one stays unread', async () => {
  const user = userEvent.setup()
  const { handlers, requests } = inbox()
  open('/notifications', member('dispatcher'), ...handlers)

  await user.click(await screen.findByRole('button', { name: 'Mark all as read' }))
  await user.click(
    within(screen.getByRole('dialog')).getByRole('button', { name: 'Mark all as read' }),
  )

  expect(await screen.findByText('2 notifications marked as read')).toBeVisible()
  expect(requests).toEqual([{ before: '2026-12-24T08:00:02Z' }])
  await waitFor(() => expect(unread()).not.toHaveTextContent('unread'))
})

it('saves only the preferences that were changed', async () => {
  const user = userEvent.setup()
  let saved: Schemas['PreferencesUpdate'] | undefined
  const row = (category: Schemas['NotificationCategory']): Schemas['PreferenceRead'] => ({
    category,
    in_app: true,
    in_app_min_severity: 'info',
    email: false,
    email_min_severity: 'critical',
    customized: false,
  })
  const preferences = [row('shipment'), row('vehicle')]
  open(
    '/notifications/preferences',
    member('dispatcher'),
    http.get(url('/notifications/preferences'), () =>
      HttpResponse.json({ email_available: true, preferences }),
    ),
    http.put(url('/notifications/preferences'), async ({ request }) => {
      saved = (await request.json()) as Schemas['PreferencesUpdate']
      return HttpResponse.json({ email_available: true, preferences })
    }),
  )
  const channel = await screen.findByLabelText('Shipments in the app')
  expect(screen.getByRole('button', { name: 'Save preferences' })).toBeDisabled()
  await user.selectOptions(channel, 'Nothing')
  await user.selectOptions(screen.getByLabelText('Shipments by e-mail'), 'Warning and critical')
  await user.click(screen.getByRole('button', { name: 'Save preferences' }))

  await waitFor(() =>
    expect(saved).toEqual({
      preferences: [
        {
          category: 'shipment',
          in_app: false,
          in_app_min_severity: 'info',
          email: true,
          email_min_severity: 'warning',
        },
      ],
    }),
  )
})
