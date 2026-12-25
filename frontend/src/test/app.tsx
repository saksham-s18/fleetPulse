import { render } from '@testing-library/react'
import { http, HttpResponse, type HttpHandler } from 'msw'
import { createMemoryRouter } from 'react-router'
import { RouterProvider } from 'react-router/dom'
import type { MyOrganization, Permission, Schemas, SessionAccess } from '@/api/types'
import { routes } from '@/app/routes'
import { SessionProvider } from '@/auth/SessionProvider'
import type { OrganizationSettings } from '@/auth/access'
import roles from './roles.json'
import { server } from './server'

const DAY = '2026-12-01T08:00:00Z'

export const url = (path: string) => `*/api/v1${path}`

export function refusal(
  status: number,
  code: string,
  message: string,
  details: unknown = null,
): HttpResponse<Schemas['ErrorResponse']> {
  return HttpResponse.json({ error: { code, message, details } }, { status })
}

export function pageOf<T>(items: T[], total = items.length) {
  return { items, total, page: 1, page_size: 25, pages: Math.ceil(total / 25) }
}

export function organization(
  id: string,
  name: string,
  status: Schemas['OrganizationStatus'] = 'active',
): Schemas['OrganizationRead'] {
  return {
    id,
    name,
    slug: name.toLowerCase().replaceAll(' ', '-'),
    status,
    status_reason: null,
    status_changed_at: null,
    contact_email: null,
    contact_phone: null,
    country: 'DE',
    created_at: DAY,
    updated_at: DAY,
  }
}

const SETTINGS: OrganizationSettings = {
  timezone: 'Europe/Berlin',
  distance_unit: 'km',
  gps_stale_after_seconds: 300,
  device_offline_after_seconds: 900,
  license_expiry_warning_days: 30,
  invitation_ttl_hours: 72,
  suspicious_auth_failure_threshold: 10,
}

/** Permissions as the backend grants them; `npm run api:check` keeps them so. */
export function permissionsOf(role: Schemas['OrganizationRole']): Permission[] {
  return roles[role] as Permission[]
}

export interface Member {
  organization: Schemas['OrganizationRead']
  role: Schemas['OrganizationRole']
}

/**
 * A backend that knows one person: signing in, choosing and changing the
 * organization work as the API does it. Everything else is up to the test.
 */
export class FakeBackend {
  signedIn = true
  /** Tokens before this one are refused. */
  validFrom = 1
  serial = 0
  readonly email = 'kim@example.test'

  constructor(public members: Member[]) {}

  /** The organizations each request was made in, by path. */
  readonly seen: { path: string; organization: string | null }[] = []

  access(id: string | null): SessionAccess | null {
    const active = this.members.filter((member) => member.organization.status === 'active')
    const member =
      id === null
        ? this.members.length === 1
          ? this.members[0]
          : undefined
        : this.members.find((candidate) => candidate.organization.id === id)
    if (id !== null && !member) return null
    const usable = member?.organization.status === 'active'
    return {
      user: {
        id: 'user-1',
        email: this.email,
        is_active: true,
        roles: [],
        last_login_at: DAY,
        created_at: DAY,
        updated_at: DAY,
      },
      organization_id: member?.organization.id ?? null,
      organization_role: member?.role ?? null,
      organization_status: member?.organization.status ?? 'active',
      organization_choice_required: !member && active.length > 1,
      permissions: member && usable ? permissionsOf(member.role) : [],
    }
  }

  private token() {
    return HttpResponse.json({
      access_token: `h.e30.${++this.serial}`,
      token_type: 'bearer',
      expires_in: 900,
    })
  }

  /** `null` when the request may go on. */
  refuses(request: Request) {
    const token = Number(request.headers.get('Authorization')?.split('.').at(-1))
    return this.signedIn && token >= this.validFrom
      ? null
      : refusal(401, 'unauthorized', 'Could not validate credentials.')
  }

  handlers(): HttpHandler[] {
    const memberships = (): MyOrganization[] =>
      this.members.map((member) => ({
        membership_id: `m-${member.organization.id}`,
        membership_status: 'active',
        organization: member.organization,
        role: member.role,
      }))
    return [
      http.post(url('/auth/session/refresh'), () =>
        this.signedIn ? this.token() : refusal(401, 'unauthorized', 'Not signed in.'),
      ),
      http.post(url('/auth/session'), async ({ request }) => {
        const body = (await request.json()) as { password: string }
        if (body.password !== 'right') return refusal(401, 'unauthorized', 'Wrong credentials.')
        this.signedIn = true
        return this.token()
      }),
      http.delete(url('/auth/session'), () => {
        this.signedIn = false
        return new HttpResponse(null, { status: 204 })
      }),
      http.get(url('/auth/session'), ({ request }) => {
        const refused = this.refuses(request)
        if (refused) return refused
        const access = this.access(request.headers.get('X-Organization-ID'))
        return access
          ? HttpResponse.json(access)
          : refusal(403, 'forbidden', 'You are not a member of this organization.')
      }),
      http.get(url('/organizations'), () => HttpResponse.json(memberships())),
      http.get(url('/organizations/:id'), ({ params }) =>
        HttpResponse.json(
          this.members.find((member) => member.organization.id === params.id)?.organization,
        ),
      ),
      http.get(url('/organizations/:id/settings'), () => HttpResponse.json(SETTINGS)),
      http.get(url('/notifications/unread-count'), () => HttpResponse.json({ unread: 0 })),
    ]
  }

  /** An endpoint of the open organization; refuses an ended session as the API does. */
  read(path: string, answer: (organization: string | null, request: Request) => Response) {
    return http.get(url(path), ({ request }) => {
      const id = request.headers.get('X-Organization-ID')
      this.seen.push({ path, organization: id })
      return this.refuses(request) ?? answer(id, request)
    })
  }
}

export const NORDLICHT = organization('org-n', 'Nordlicht Logistics')
export const RHINE = organization('org-r', 'Rhine Cargo')

/** Opens the application at `path` as somebody who is signed in. */
export function open(path: string, backend: FakeBackend, ...handlers: HttpHandler[]) {
  server.use(...handlers, ...backend.handlers())
  const router = createMemoryRouter(routes, { initialEntries: [path] })
  render(
    <SessionProvider>
      <RouterProvider router={router} />
    </SessionProvider>,
  )
  return router
}

export function member(role: Schemas['OrganizationRole']) {
  return new FakeBackend([{ organization: NORDLICHT, role }])
}
