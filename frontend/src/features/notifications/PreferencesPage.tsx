import { useState } from 'react'
import { api, call } from '@/api/client'
import { useChange, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { ApiError } from '@/api/errors'
import { Button } from '@/components/Button'
import { ConfirmDialog } from '@/components/Dialog'
import { Page } from '@/components/Page'
import { Notice, QueryView } from '@/components/States'
import { CATEGORIES } from './categories'

type Preference = Schemas['PreferenceRead']

export function PreferencesPage() {
  const preferences = useRead(
    ['notifications', 'preferences'],
    (signal) => call(api.GET('/api/v1/notifications/preferences', { signal })),
    // What somebody is editing is not replaced under their hands.
    { staleTime: Infinity, refetchOnWindowFocus: false },
  )
  return (
    <Page
      title="Notification preferences"
      note="For you, in this organization. Other people have their own."
      back={{ to: '/notifications', label: 'Notifications' }}
    >
      <section className="panel" aria-label="Preferences">
        <QueryView query={preferences} lines={7}>
          {(data) => <Editor key={preferences.dataUpdatedAt} data={data} />}
        </QueryView>
      </section>
    </Page>
  )
}

function Editor({ data }: { data: Schemas['PreferencesRead'] }) {
  const [rows, setRows] = useState<readonly Preference[]>(data.preferences)
  const [resetting, setResetting] = useState(false)
  const changed = rows.filter((row, index) => row !== data.preferences[index])
  const save = useChange(
    (body: Schemas['PreferencesUpdate']) =>
      call(api.PUT('/api/v1/notifications/preferences', { body })),
    'Preferences saved',
  )
  const reset = useChange(
    () => call(api.DELETE('/api/v1/notifications/preferences')),
    'Back to the defaults for your role',
  )
  const edit = (category: Preference['category'], change: Partial<Preference>) =>
    setRows((current) =>
      current.map((row) => (row.category === category ? { ...row, ...change } : row)),
    )

  return (
    <form
      className="form panel__body"
      onSubmit={(event) => {
        event.preventDefault()
        save.mutate({
          preferences: changed.map((row) => ({
            category: row.category,
            in_app: row.in_app,
            in_app_min_severity: row.in_app_min_severity,
            email: row.email,
            email_min_severity: row.email_min_severity,
          })),
        })
      }}
    >
      {!data.email_available && (
        <Notice>
          This FleetPulse installation sends no e-mail. You can still choose, for the day it does.
        </Notice>
      )}
      <div className="table-wrap">
        <table className="table table--stack">
          <caption className="visually-hidden">What you are told, and where</caption>
          <thead>
            <tr>
              <th scope="col">About</th>
              <th scope="col">In the app</th>
              <th scope="col">By e-mail</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => {
              const { label, about } = CATEGORIES[row.category]
              return (
                <tr key={row.category}>
                  <th scope="row">
                    {label}
                    <div className="muted">{about}</div>
                  </th>
                  <td data-label="In the app">
                    <Channel
                      name={`${label} in the app`}
                      on={row.in_app}
                      from={row.in_app_min_severity}
                      onChange={(in_app, in_app_min_severity) =>
                        edit(row.category, { in_app, in_app_min_severity })
                      }
                    />
                  </td>
                  <td data-label="By e-mail">
                    <Channel
                      name={`${label} by e-mail`}
                      on={row.email}
                      from={row.email_min_severity}
                      onChange={(email, email_min_severity) =>
                        edit(row.category, { email, email_min_severity })
                      }
                    />
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
      {save.isError && (
        <p role="alert" className="field__error">
          {save.error instanceof ApiError ? save.error.message : 'Something went wrong. Try again.'}
        </p>
      )}
      <div className="dialog__actions">
        <Button
          disabled={!data.preferences.some((row) => row.customized)}
          onClick={() => setResetting(true)}
        >
          Use the defaults
        </Button>
        <Button type="submit" look="primary" disabled={changed.length === 0 || save.isPending}>
          {save.isPending ? 'Saving…' : 'Save preferences'}
        </Button>
      </div>
      {resetting && (
        <ConfirmDialog
          title="Use the defaults?"
          action="Use the defaults"
          onConfirm={() => reset.mutateAsync(undefined)}
          onClose={() => setResetting(false)}
        >
          Your own choices are replaced by the defaults for your role.
        </ConfirmDialog>
      )}
    </form>
  )
}

/** On or off and "from which severity" are one question to the person who answers it. */
const CHOICES = [
  { value: 'off', label: 'Nothing' },
  { value: 'info', label: 'Everything' },
  { value: 'warning', label: 'Warning and critical' },
  { value: 'critical', label: 'Critical only' },
] as const

function Channel({
  name,
  on,
  from,
  onChange,
}: {
  name: string
  on: boolean
  from: Schemas['AlertSeverity']
  onChange: (on: boolean, from: Schemas['AlertSeverity']) => void
}) {
  return (
    <select
      className="input"
      aria-label={name}
      value={on ? from : 'off'}
      onChange={(event) => {
        const { value } = event.target
        if (value === 'off') onChange(false, from)
        else onChange(true, value as Schemas['AlertSeverity'])
      }}
    >
      {CHOICES.map((option) => (
        <option key={option.value} value={option.value}>
          {option.label}
        </option>
      ))}
    </select>
  )
}
