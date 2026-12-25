import { useState } from 'react'
import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Notification, Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { ConfirmDialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { Page } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { StatusIcon, statusOptions } from '@/components/Status'
import { Pager } from '@/components/Table'
import { given, useFilters } from '@/lib/hooks'
import { categoryOptions } from './categories'

const REFRESH_MS = 60_000

export function NotificationsPage() {
  const { can } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['read', 'severity', 'category'])
  const [confirming, setConfirming] = useState(false)
  const category = given<Schemas['NotificationCategory']>(values.category)
  const query = {
    page,
    page_size: 25,
    read: values.read === '' ? undefined : values.read === 'true',
    severity: given<Schemas['AlertSeverity']>(values.severity),
    category,
  }
  const notifications = useRead(
    ['notifications', 'list', query],
    (signal) => call(api.GET('/api/v1/notifications', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  const readAll = useChange(
    (body: Schemas['MarkAllRead']) => call(api.POST('/api/v1/notifications/read-all', { body })),
    ({ updated }) =>
      updated === 1 ? '1 notification marked as read' : `${updated} notifications marked as read`,
  )
  // Only what was on screen: something that arrives meanwhile stays unread.
  const newest =
    page === 1 && !values.read && !values.severity
      ? notifications.data?.items[0]?.created_at
      : undefined
  return (
    <Page
      title="Notifications"
      actions={
        <>
          <ButtonLink to="/notifications/preferences">Preferences</ButtonLink>
          {can('notification:read') && (
            <Button
              disabled={!notifications.data || notifications.data.total === 0}
              onClick={() => setConfirming(true)}
            >
              Mark all as read
            </Button>
          )}
        </>
      }
    >
      <div className="filters">
        <SelectFilter
          label="Show"
          value={values.read}
          options={[
            { value: 'false', label: 'Unread' },
            { value: 'true', label: 'Read' },
          ]}
          onChange={(read) => update({ read })}
        />
        <SelectFilter
          label="Severity"
          value={values.severity}
          options={statusOptions('severity')}
          onChange={(severity) => update({ severity })}
        />
        <SelectFilter
          label="About"
          value={values.category}
          options={categoryOptions}
          onChange={(value) => update({ category: value })}
        />
      </div>
      <section className="panel" aria-label="Notifications">
        <QueryView query={notifications} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No notification matches these filters"
                  action={
                    <Button onClick={() => update({ read: '', severity: '', category: '' })}>
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="No notifications yet">
                  Your preferences decide what you are told here.
                </Empty>
              )
            ) : (
              <>
                <NotificationFeed notifications={data.items} />
                <Pager page={data} onPage={setPage} noun={['notification', 'notifications']} />
              </>
            )
          }
        </QueryView>
      </section>
      {confirming && (
        <ConfirmDialog
          title="Mark all as read?"
          action="Mark all as read"
          onConfirm={() =>
            readAll.mutateAsync({
              ...(category ? { category } : {}),
              ...(newest ? { before: newest } : {}),
            })
          }
          onClose={() => setConfirming(false)}
        >
          {category
            ? 'All unread notifications of the chosen kind, also on other pages and with another severity.'
            : 'All unread notifications, also those on other pages and those hidden by the filters.'}
        </ConfirmDialog>
      )}
    </Page>
  )
}

const SUBJECTS = [
  ['shipment_id', 'Shipment', '/shipments/'],
  ['vehicle_id', 'Vehicle', '/vehicles/'],
  ['driver_id', 'Driver', '/drivers/'],
  ['device_id', 'Device', '/devices/'],
] as const

/** The pages about what a notification names. */
function links({ subject, category }: Notification) {
  const found: { label: string; to: string }[] = SUBJECTS.flatMap(([key, label, path]) => {
    const id = subject[key]
    return typeof id === 'string' ? [{ label, to: path + id }] : []
  })
  const vehicle = subject.vehicle_id
  if (typeof subject.maintenance_id === 'string' && typeof vehicle === 'string')
    found.push({ label: 'Maintenance', to: `/vehicles/${vehicle}/maintenance` })
  if (category === 'report') found.push({ label: 'Reports', to: '/reports/files' })
  return found
}

export function NotificationFeed({ notifications }: { notifications: readonly Notification[] }) {
  const { format } = useAccess()
  const mark = useCommand(({ id, read }: { id: string; read: boolean }) =>
    call(
      api.POST(
        read
          ? '/api/v1/notifications/{notification_id}/read'
          : '/api/v1/notifications/{notification_id}/unread',
        { params: { path: { notification_id: id } } },
      ),
    ),
  )
  return (
    <ul className="feed">
      {notifications.map((item) => {
        const unread = item.read_at === null
        return (
          <li key={item.id} className={unread ? 'is-unread' : undefined}>
            <span className="feed__icon">
              <StatusIcon of="severity" value={item.severity} />
            </span>
            <span className="feed__title">
              {unread && <span className="visually-hidden">Unread: </span>}
              {item.title}
            </span>
            <time className="feed__meta" dateTime={item.occurred_at}>
              {format.shortDateTime(item.occurred_at)}
            </time>
            <span className="feed__text">{item.body}</span>
            <span className="feed__actions">
              {links(item).map(({ label, to }) => (
                <Link
                  key={label}
                  to={to}
                  onClick={() => {
                    if (unread) mark.run({ id: item.id, read: true })
                  }}
                >
                  {label}
                </Link>
              ))}
              <Button
                small
                look="quiet"
                disabled={mark.busy}
                onClick={() => mark.run({ id: item.id, read: unread })}
              >
                {unread ? 'Mark as read' : 'Mark as unread'}
                <span className="visually-hidden">: {item.title}</span>
              </Button>
            </span>
          </li>
        )
      })}
    </ul>
  )
}
