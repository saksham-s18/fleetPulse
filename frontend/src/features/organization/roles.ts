import { useMemo } from 'react'
import { api, call } from '@/api/client'
import { readAll } from '@/api/pages'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { humanize } from '@/lib/format'

export type Role = Schemas['OrganizationRole']
export type Member = Schemas['MemberRead']

export const ROLE_ABOUT: Record<Role, string> = {
  owner: 'Everything, including the organization itself.',
  admin: 'Everything operational, the members and the settings.',
  fleet_manager:
    'Vehicles, drivers, devices, maintenance, geofences and reports, besides dispatching.',
  dispatcher: 'Shipments, assignments, routes and alerts. Everything else can be read.',
  analyst: 'Everything can be read, nothing changed.',
}

const NONE: Role[] = []
const MEMBER_PAGES = 10

/** The roles that the reader may grant, change and take away, as the API defines them. */
export function useManagedRoles(): Role[] {
  const { can, role } = useAccess()
  const roles = useRead(['roles'], (signal) => call(api.GET('/api/v1/roles', { signal })), {
    enabled: can('member:manage'),
    staleTime: Infinity,
  })
  return roles.data?.find((entry) => entry.role === role)?.manages ?? NONE
}

export function roleOptions(roles: readonly Role[]) {
  return roles.map((role) => ({ value: role, label: humanize(role) }))
}

/** Names the person behind an account: people are recorded by id only. */
export function usePeople(): (userId: string | null) => string | null {
  const { can, organization } = useAccess()
  const members = useRead(
    ['members', 'everybody'],
    (signal) =>
      readAll(
        (page) =>
          call(
            api.GET('/api/v1/organizations/{organization_id}/members', {
              signal,
              params: {
                path: { organization_id: organization.id },
                query: { page, page_size: 100 },
              },
            }),
          ),
        MEMBER_PAGES,
      ),
    { enabled: can('member:read'), staleTime: 60_000 },
  )
  return useMemo(() => {
    const byId = new Map(members.data?.items.map((member) => [member.user_id, member.email]))
    return (userId) => {
      if (userId === null || !members.data) return null
      return byId.get(userId) ?? (members.data.complete ? 'Former member' : null)
    }
  }, [members.data])
}
