import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { api, call, publicApi, selectOrganization, session } from '@/api/client'
import { ApiError } from '@/api/errors'
import type { Schemas } from '@/api/types'
import { explainSignIn, NEW_PASSWORD } from '@/auth/explain'
import { rememberOrganization } from '@/auth/remembered'
import { Button } from '@/components/Button'
import { useTitle } from '@/components/Page'
import { Loading } from '@/components/States'
import { createFormat, humanize } from '@/lib/format'

interface Opened {
  code: string
  invitation: Schemas['InvitationPreview']
  /** Whoever is signed in in this browser. */
  user: string | null
}

const format = createFormat({
  timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  distanceUnit: 'km',
})

/** The code stands behind the #, so that it never reaches a server log. */
function takeCode(): string {
  const code = new URLSearchParams(window.location.hash.slice(1)).get('code') ?? ''
  // Nor does it stay in the address bar or the history.
  if (code) window.history.replaceState(null, '', window.location.pathname)
  return code
}

async function signedInUser(): Promise<string | null> {
  if ((await session.accessToken()) === null) return null
  return (await call(api.GET('/api/v1/auth/session'))).user.email
}

async function openInvitation(code: string): Promise<Opened> {
  // Whatever organization was used here before has nothing to do with this one.
  selectOrganization(null)
  const [invitation, user] = await Promise.all([
    call(publicApi.POST('/api/v1/invitations/preview', { body: { token: code } })),
    signedInUser(),
  ])
  return { code, invitation, user }
}

const explain = (error: unknown) =>
  error instanceof ApiError ? error.message : 'Something went wrong. Try again.'

/** Turns an invitation into a membership, with or without an account. */
export function InvitationPage({ onDone }: { onDone: () => void }) {
  useTitle('Invitation')
  const [first] = useState(takeCode)
  const [opened, setOpened] = useState<Opened | null>(null)
  const [busy, setBusy] = useState(first !== '')
  const [problem, setProblem] = useState<string | null>(null)

  const open = useCallback(async (code: string) => {
    setBusy(true)
    setProblem(null)
    try {
      setOpened(await openInvitation(code))
    } catch (error) {
      setProblem(explain(error))
    } finally {
      setBusy(false)
    }
  }, [])
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- starts the first load
    if (first) void open(first)
  }, [first, open])

  if (opened) {
    return (
      <Frame title={`Join ${opened.invitation.organization_name}`}>
        <Join
          key={opened.user}
          opened={opened}
          onSignedOut={() => setOpened({ ...opened, user: null })}
          onDone={onDone}
        />
      </Frame>
    )
  }
  if (busy) {
    return (
      <Frame title="Your invitation">
        <Loading lines={3} label="Opening the invitation" />
      </Frame>
    )
  }
  return (
    <Frame title="Your invitation">
      <CodeForm problem={problem} onOpen={(code) => void open(code)} />
      <p className="muted">
        <a href="/">Go to FleetPulse</a>
      </p>
    </Frame>
  )
}

function Frame({ title, children }: { title: string; children: ReactNode }) {
  return (
    <main className="standalone">
      <div className="standalone__box">
        <h1>{title}</h1>
        {children}
      </div>
    </main>
  )
}

function CodeForm({ problem, onOpen }: { problem: string | null; onOpen: (code: string) => void }) {
  const [text, setText] = useState('')
  return (
    <form
      className="form"
      onSubmit={(event) => {
        event.preventDefault()
        // People paste the whole link as well.
        onOpen(text.trim().replace(/^.*#code=/, ''))
      }}
    >
      {problem && (
        <p role="alert" className="field__error">
          {problem} Ask whoever invited you for a new link.
        </p>
      )}
      <div className="field">
        <label className="field__label" htmlFor="code">
          Invitation code
        </label>
        <input
          id="code"
          className="input"
          autoComplete="off"
          spellCheck={false}
          required
          value={text}
          onChange={(event) => setText(event.target.value)}
        />
        <p className="field__hint">The code, or the whole link you were given</p>
      </div>
      <Button type="submit" look="primary">
        Open invitation
      </Button>
    </form>
  )
}

function Join({
  opened: { code, invitation, user },
  onSignedOut,
  onDone,
}: {
  opened: Opened
  onSignedOut: () => void
  onDone: () => void
}) {
  const { email, role, expires_at, account_exists: exists, organization_name: name } = invitation
  const [password, setPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [problem, setProblem] = useState<string | null>(null)

  async function run(join: () => Promise<Schemas['OrganizationRead'] | null>) {
    setBusy(true)
    setProblem(null)
    try {
      const organization = await join()
      if (organization) {
        rememberOrganization(organization.id)
        onDone()
      }
    } catch (error) {
      setProblem(explain(error))
      setBusy(false)
    }
  }
  const accept = async () =>
    (await call(api.POST('/api/v1/invitations/accept', { body: { token: code } }))).organization

  const alert = problem && (
    <p role="alert" className="field__error">
      {problem}
    </p>
  )
  const about = (
    <p>
      {email} is invited as {humanize(role).toLowerCase()}, until {format.dateTime(expires_at)}.
    </p>
  )
  if (user !== null && user !== email) {
    return (
      <>
        {about}
        <p>You are signed in as {user}, which is another account.</p>
        {alert}
        <Button
          look="primary"
          disabled={busy}
          onClick={() =>
            void run(async () => {
              await session.signOut()
              onSignedOut()
              return null
            })
          }
        >
          Sign out and continue
        </Button>
      </>
    )
  }
  if (user !== null) {
    return (
      <>
        {about}
        {alert}
        <Button look="primary" disabled={busy} onClick={() => void run(accept)}>
          Join {name}
        </Button>
      </>
    )
  }

  const signIn = async () => {
    try {
      await session.signIn(email, password)
    } catch (error) {
      setPassword('')
      throw error instanceof ApiError
        ? new ApiError(error.status, error.code, explainSignIn(error))
        : error
    }
  }
  return (
    <>
      {about}
      <form
        className="form"
        onSubmit={(event) => {
          event.preventDefault()
          void run(async () => {
            if (exists) {
              await signIn()
              return accept()
            }
            const { organization } = await call(
              publicApi.POST('/api/v1/invitations/register', { body: { token: code, password } }),
            )
            // This browser's own session, with the cookie that keeps it.
            await signIn()
            return organization
          })
        }}
      >
        {/* So that password managers know whose password it is. */}
        <input
          className="visually-hidden"
          name="email"
          type="email"
          autoComplete="username"
          tabIndex={-1}
          aria-hidden
          readOnly
          value={email}
        />
        <div className="field">
          <label className="field__label" htmlFor="password">
            {exists ? 'Password' : 'Choose a password'}
          </label>
          <input
            id="password"
            className="input"
            type="password"
            autoComplete={exists ? 'current-password' : 'new-password'}
            required
            {...(exists
              ? {}
              : { minLength: NEW_PASSWORD.minLength, maxLength: NEW_PASSWORD.maxLength })}
            value={password}
            onChange={(event) => setPassword(event.target.value)}
          />
          {!exists && <p className="field__hint">{NEW_PASSWORD.hint}</p>}
        </div>
        {alert}
        <Button type="submit" look="primary" disabled={busy}>
          {exists ? 'Sign in and join' : 'Create account and join'}
        </Button>
      </form>
    </>
  )
}
