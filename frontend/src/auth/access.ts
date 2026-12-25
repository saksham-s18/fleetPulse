import { createContext, use } from 'react'
import type { MyOrganization, Permission, Schemas } from '@/api/types'
import type { Format } from '@/lib/format'

export type OrganizationSettings = Required<Schemas['OrganizationSettings']>

/** Who is signed in, where they act and what they may do there. */
export interface Access {
  user: Schemas['UserRead']
  organization: Schemas['OrganizationRead']
  /** `null` when access comes from a platform role, not from a membership. */
  role: Schemas['OrganizationRole'] | null
  memberships: readonly MyOrganization[]
  settings: OrganizationSettings
  format: Format
  /**
   * Whether to offer an action. The API decides whether it is allowed: this only
   * spares people buttons that would be refused.
   */
  can: (...permissions: Permission[]) => boolean
  switchOrganization: (id: string) => void
  signOut: () => void
  /** Reads the permissions again, e.g. after the API refused something. */
  recheck: () => void
}

export const AccessContext = createContext<Access | null>(null)

export function useAccess(): Access {
  const access = use(AccessContext)
  if (!access) throw new Error('useAccess needs a signed-in user')
  return access
}

export function useFormat(): Format {
  return useAccess().format
}
