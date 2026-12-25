import type { ReactNode } from 'react'
import { isRouteErrorResponse, useRouteError } from 'react-router'
import type { Permission } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { Page } from '@/components/Page'
import { Empty } from '@/components/States'

/** A page that needs permissions. The API refuses its data in any case. */
export function Guard({ needs, children }: { needs: Permission[]; children: ReactNode }) {
  const { can, role } = useAccess()
  if (can(...needs)) return children
  return (
    <Page title="You cannot see this page">
      <div className="panel">
        <Empty title="Your role does not include it">
          {role
            ? `An owner or admin of the organization can give you another role than ${role.replaceAll('_', ' ')}.`
            : 'Ask an owner or admin of the organization.'}
        </Empty>
      </div>
    </Page>
  )
}

export function NotFoundPage() {
  return (
    <Page title="Page not found">
      <div className="panel">
        <Empty
          title="There is nothing at this address"
          action={<ButtonLink to="/">Go to the overview</ButtonLink>}
        />
      </div>
    </Page>
  )
}

export function RouteFailure() {
  const error = useRouteError()
  if (isRouteErrorResponse(error) && error.status === 404) return <NotFoundPage />
  // A new release removes the files of the one that is still open in this tab.
  return (
    <Page title="This page did not open">
      <div className="panel">
        <Empty
          title="Something went wrong"
          action={<Button onClick={() => window.location.reload()}>Reload</Button>}
        >
          Reload the page. If FleetPulse was just updated, that is all it needs.
        </Empty>
      </div>
    </Page>
  )
}
