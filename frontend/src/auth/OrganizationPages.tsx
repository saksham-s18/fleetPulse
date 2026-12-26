import type { ReactNode } from 'react'
import type { MyOrganization, Schemas } from '@/api/types'
import { Button } from '@/components/Button'
import { useTitle } from '@/components/Page'
import { humanize } from '@/lib/format'

interface Common {
  email: string
  memberships: readonly MyOrganization[]
  onSwitch: (id: string) => void
  onSignOut: () => void
}

function Standalone({
  title,
  email,
  onSignOut,
  children,
}: {
  title: string
  email: string
  onSignOut: () => void
  children: ReactNode
}) {
  useTitle(title)
  return (
    <main className="standalone">
      <div className="standalone__box">
        <h1>{title}</h1>
        {children}
        <p className="muted">
          Signed in as {email}.{' '}
          <Button look="quiet" small onClick={onSignOut}>
            Sign out
          </Button>
        </p>
      </div>
    </main>
  )
}

function OrganizationList({ memberships, onSwitch }: Pick<Common, 'memberships' | 'onSwitch'>) {
  return (
    <ul className="panel">
      {memberships.map(({ organization, role }) => (
        <li key={organization.id}>
          <button
            type="button"
            className="live__item"
            disabled={organization.status !== 'active'}
            onClick={() => onSwitch(organization.id)}
          >
            <strong>{organization.name}</strong>
            <span className="muted">
              {organization.status === 'active' ? humanize(role) : humanize(organization.status)}
            </span>
          </button>
        </li>
      ))}
    </ul>
  )
}

export function ChooseOrganization(props: Common) {
  return (
    <Standalone title="Choose an organization" {...props}>
      <p>You belong to several. You can change it later in the menu.</p>
      <OrganizationList {...props} />
    </Standalone>
  )
}

export function SuspendedOrganization({
  organization,
  ...props
}: Common & { organization: Schemas['OrganizationRead'] | null }) {
  const others = props.memberships.filter(
    (item) => item.organization.id !== organization?.id && item.organization.status === 'active',
  )
  const status = organization?.status === 'closed' ? 'closed' : 'suspended'
  return (
    <Standalone title={`${organization?.name ?? 'This organization'} is ${status}`} {...props}>
      <p>
        Its data is kept, but nobody can use it at the moment. Ask the operator of this FleetPulse
        installation{status === 'suspended' ? ' to reactivate it' : ''}.
      </p>
      {others.length > 0 && (
        <>
          <h2>Your other organizations</h2>
          <OrganizationList memberships={others} onSwitch={props.onSwitch} />
        </>
      )}
    </Standalone>
  )
}

export function NoOrganization(props: Common) {
  return (
    <Standalone title="You do not belong to an organization" {...props}>
      <p>
        Ask an owner or admin of your organization to invite {props.email}. If you have an
        invitation, <a href="/invitation">open it here</a>.
      </p>
    </Standalone>
  )
}
