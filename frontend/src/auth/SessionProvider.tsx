import { QueryClientProvider } from '@tanstack/react-query'
import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { api, call, selectOrganization, session } from '@/api/client'
import { ApiError } from '@/api/errors'
import { createQueryClient, onRefusal } from '@/api/queries'
import type { SessionEnd } from '@/api/session'
import type { MyOrganization, Schemas, SessionAccess } from '@/api/types'
import { Button } from '@/components/Button'
import { Loading } from '@/components/States'
import { ToastProvider } from '@/components/toast'
import { createFormat } from '@/lib/format'
import { AccessContext, type Access, type OrganizationSettings } from './access'
import { LoginPage } from './LoginPage'
import { ChooseOrganization, NoOrganization, SuspendedOrganization } from './OrganizationPages'

const SELECTED = 'fleetpulse.organization'

/** This tab's organization, or the one used last: two tabs may show two of them. */
function rememberedOrganization() {
  return sessionStorage.getItem(SELECTED) ?? localStorage.getItem(SELECTED)
}

function rememberOrganization(id: string | null) {
  for (const storage of [sessionStorage, localStorage]) {
    if (id === null) storage.removeItem(SELECTED)
    else storage.setItem(SELECTED, id)
  }
}

interface SignedIn {
  access: SessionAccess
  memberships: MyOrganization[]
  /** Only for an active organization the user may read. */
  organization: Schemas['OrganizationRead'] | null
  settings: OrganizationSettings | null
}

type State =
  | { phase: 'loading' }
  | { phase: 'signed-out'; reason: SessionEnd | null }
  | { phase: 'failed'; message: string }
  | ({ phase: 'signed-in' } & SignedIn)

async function readAccess(): Promise<SessionAccess> {
  selectOrganization(rememberedOrganization())
  try {
    return await call(api.GET('/api/v1/auth/session'))
  } catch (error) {
    if (!(error instanceof ApiError) || error.status !== 403) throw error
    // No longer a member of the remembered organization: start over without it.
    rememberOrganization(null)
    selectOrganization(null)
    return call(api.GET('/api/v1/auth/session'))
  }
}

async function loadSession(): Promise<SignedIn | null> {
  if ((await session.accessToken()) === null) return null
  const access = await readAccess()
  selectOrganization(access.organization_id)
  const memberships = await call(api.GET('/api/v1/organizations'))
  const id = access.organization_id
  if (id === null || !access.permissions.includes('organization:read'))
    return { access, memberships, organization: null, settings: null }
  const params = { path: { organization_id: id } }
  const [organization, settings] = await Promise.all([
    call(api.GET('/api/v1/organizations/{organization_id}', { params })),
    call(api.GET('/api/v1/organizations/{organization_id}/settings', { params })),
  ])
  return { access, memberships, organization, settings: settings as OrganizationSettings }
}

export function SessionProvider({ children }: { children: ReactNode }) {
  const [state, setState] = useState<State>({ phase: 'loading' })
  // Answers of a load that a newer one, or a sign-out, has overtaken are dropped.
  const latest = useRef(0)

  const load = useCallback(async (quiet = false) => {
    const run = ++latest.current
    if (!quiet) setState({ phase: 'loading' })
    try {
      const loaded = await loadSession()
      if (run !== latest.current) return
      setState(
        loaded === null ? { phase: 'signed-out', reason: null } : { phase: 'signed-in', ...loaded },
      )
    } catch (error) {
      if (run !== latest.current) return
      if (error instanceof ApiError && error.status === 401) {
        setState({ phase: 'signed-out', reason: 'expired' })
      } else if (!quiet) {
        const message = error instanceof ApiError ? error.message : 'Something went wrong.'
        setState({ phase: 'failed', message })
      }
    }
  }, [])

  useEffect(() => {
    const unsubscribe = session.subscribe((reason) => {
      latest.current += 1
      setState((current) => {
        if (reason === 'replaced') return { phase: 'loading' }
        // Never having been signed in is not an expired session.
        const was = current.phase === 'signed-in' ? reason : null
        return { phase: 'signed-out', reason: was }
      })
      if (reason === 'replaced') void load()
    })
    // eslint-disable-next-line react-hooks/set-state-in-effect -- starts the first load
    void load()
    return unsubscribe
  }, [load])

  const switchOrganization = useCallback(
    (id: string) => {
      rememberOrganization(id)
      void load()
    },
    [load],
  )
  const signOut = useCallback(() => {
    // The session ends here at once; the server is told as soon as it can be reached.
    void session.signOut().catch(() => undefined)
  }, [])

  switch (state.phase) {
    case 'loading':
      return (
        <main className="standalone">
          <div className="standalone__box">
            <Loading lines={3} label="Opening FleetPulse" />
          </div>
        </main>
      )
    case 'failed':
      return (
        <main className="standalone">
          <div className="standalone__box" role="alert">
            <h1>FleetPulse did not open</h1>
            <p>{state.message}</p>
            <div>
              <Button look="primary" onClick={() => void load()}>
                Try again
              </Button>
            </div>
          </div>
        </main>
      )
    case 'signed-out':
      return <LoginPage reason={state.reason} onSignedIn={() => void load()} />
    case 'signed-in':
      return (
        <OrganizationGate
          state={state}
          onSwitch={switchOrganization}
          onSignOut={signOut}
          onRecheck={() => void load(true)}
        >
          {children}
        </OrganizationGate>
      )
  }
}

function OrganizationGate({
  state,
  onSwitch,
  onSignOut,
  onRecheck,
  children,
}: {
  state: SignedIn
  onSwitch: (id: string) => void
  onSignOut: () => void
  onRecheck: () => void
  children: ReactNode
}) {
  const { access, memberships, organization, settings } = state
  const value = useMemo<Access | null>(() => {
    if (!organization || !settings) return null
    const granted = new Set(access.permissions)
    return {
      user: access.user,
      organization,
      role: access.organization_role,
      memberships,
      settings,
      format: createFormat({
        timezone: settings.timezone,
        distanceUnit: settings.distance_unit,
      }),
      can: (...permissions) => permissions.every((permission) => granted.has(permission)),
      switchOrganization: onSwitch,
      signOut: onSignOut,
      recheck: onRecheck,
    }
  }, [access, memberships, organization, settings, onSwitch, onSignOut, onRecheck])

  const common = { email: access.user.email, memberships, onSwitch, onSignOut }
  if (value !== null) {
    return (
      <Workspace key={`${access.user.id}/${value.organization.id}`} access={value}>
        {children}
      </Workspace>
    )
  }
  if (access.organization_status !== 'active') {
    const current = memberships.find((item) => item.organization.id === access.organization_id)
    return <SuspendedOrganization {...common} organization={current?.organization ?? null} />
  }
  if (memberships.length === 0) return <NoOrganization {...common} />
  return <ChooseOrganization {...common} />
}

const RECHECK_INTERVAL_MS = 10_000

/** Everything below belongs to one user in one organization, cached data included. */
function Workspace({ access, children }: { access: Access; children: ReactNode }) {
  const [client] = useState(createQueryClient)
  const { recheck } = access
  useEffect(() => {
    let last = 0
    return onRefusal(client, () => {
      if (Date.now() - last < RECHECK_INTERVAL_MS) return
      last = Date.now()
      recheck()
    })
  }, [client, recheck])
  useEffect(() => () => client.clear(), [client])
  return (
    <AccessContext value={access}>
      <QueryClientProvider client={client}>
        <ToastProvider>{children}</ToastProvider>
      </QueryClientProvider>
    </AccessContext>
  )
}
