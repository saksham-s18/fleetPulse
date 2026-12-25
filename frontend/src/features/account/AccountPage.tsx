import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Facts, Page, Panel } from '@/components/Page'
import { Table } from '@/components/Table'
import { duration, humanize } from '@/lib/format'

const ROLE_ABOUT: Record<string, string> = {
  owner: 'Everything, including the organization itself.',
  admin: 'Everything operational, the members and the settings.',
  fleet_manager: 'Vehicles, drivers, devices, maintenance and reports, besides dispatching.',
  dispatcher: 'Shipments, assignments and alerts. Everything else can be read.',
  analyst: 'Everything can be read, nothing changed.',
}

export function AccountPage() {
  const { user, organization, role, memberships, settings, format, switchOrganization, signOut } =
    useAccess()
  return (
    <Page title="Account" actions={<Button onClick={signOut}>Sign out</Button>}>
      <div className="columns columns--even">
        <Panel title="You">
          <Facts
            facts={[
              ['E-mail', user.email],
              ['Last sign-in', format.dateTime(user.last_login_at)],
              ['Account since', format.date(user.created_at)],
            ]}
          />
        </Panel>
        <Panel title={organization.name}>
          <Facts
            facts={[
              ['Your role', role ? humanize(role) : user.roles.map(humanize).join(', ')],
              ['Time zone', settings.timezone],
              ['Distances in', settings.distance_unit === 'mi' ? 'Miles' : 'Kilometres'],
              ['Position is stale after', duration(settings.gps_stale_after_seconds)],
              ['Device is offline after', duration(settings.device_offline_after_seconds)],
              ['Licence warning', `${settings.license_expiry_warning_days} days ahead`],
            ]}
          />
          {role && <p className="muted account__role">{ROLE_ABOUT[role]}</p>}
        </Panel>
      </div>
      <Panel title="Your organizations" flush>
        <Table
          caption="Your organizations"
          rows={memberships}
          rowKey={(item) => item.membership_id}
          columns={[
            { header: 'Name', cell: (item) => item.organization.name },
            { header: 'Role', cell: (item) => humanize(item.role) },
            { header: 'Status', cell: (item) => humanize(item.organization.status) },
            {
              header: '',
              cell: (item) =>
                item.organization.id === organization.id ? (
                  'You are here'
                ) : (
                  <Button
                    small
                    disabled={item.organization.status !== 'active'}
                    onClick={() => switchOrganization(item.organization.id)}
                  >
                    Switch
                    <span className="visually-hidden"> to {item.organization.name}</span>
                  </Button>
                ),
            },
          ]}
        />
      </Panel>
    </Page>
  )
}
