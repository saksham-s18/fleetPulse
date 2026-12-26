import { useState, type ReactNode } from 'react'
import { useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Permission } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Guard, NotFoundPage } from '@/app/Guard'
import { SelectFilter } from '@/components/Filters'
import { Page, Panel, Tabs } from '@/components/Page'
import { ActivityList } from '@/features/shared/ActivityList'
import { given } from '@/lib/hooks'
import { Invitations } from './Invitations'
import { Members } from './Members'
import { usePeople } from './roles'
import { Settings } from './Settings'

const TABS: { path: string; label: string; needs: Permission[]; view: ReactNode }[] = [
  { path: '', label: 'Settings', needs: [], view: <Settings /> },
  { path: 'members', label: 'Members', needs: ['member:read'], view: <Members /> },
  { path: 'invitations', label: 'Invitations', needs: ['member:read'], view: <Invitations /> },
  { path: 'activity', label: 'Activity', needs: ['audit:read'], view: <Activity /> },
]

export function OrganizationPage() {
  const { tab = '' } = useParams()
  const { can, organization } = useAccess()
  const open = TABS.find((entry) => entry.path === tab)
  if (!open) return <NotFoundPage />
  if (!can(...open.needs)) return <Guard needs={open.needs}>{null}</Guard>
  return (
    <Page title={organization.name}>
      <Tabs
        label="Organization"
        tabs={TABS.filter(({ needs }) => can(...needs)).map(({ path, label }) => ({
          to: path ? `/organization/${path}` : '/organization',
          label,
          end: path === '',
        }))}
      />
      {open.view}
    </Page>
  )
}

const ABOUT = {
  organization: 'The organization',
  membership: 'Members',
  invitation: 'Invitations',
  device_credential: 'Device credentials',
  geofence: 'Geofences',
  route: 'Routes',
  maintenance: 'Maintenance',
  vehicle: 'Vehicles',
  driver: 'Drivers',
  device: 'Devices',
  shipment: 'Shipments',
}

function Activity() {
  const { organization } = useAccess()
  const nameOf = usePeople()
  const [page, setPage] = useState(1)
  const [about, setAbout] = useState('')
  const query = { page, page_size: 25, resource_type: given(about) }
  const events = useRead(
    ['organization', 'activity', query],
    (signal) =>
      call(
        api.GET('/api/v1/organizations/{organization_id}/audit-events', {
          signal,
          params: { path: { organization_id: organization.id }, query },
        }),
      ),
    { keep: true },
  )
  return (
    <Panel
      title="Activity"
      note="Who changed what, newest first. Nobody can alter these entries."
      flush
      actions={
        <SelectFilter
          label="About"
          value={about}
          options={Object.entries(ABOUT).map(([value, label]) => ({ value, label }))}
          onChange={(value) => {
            setAbout(value)
            setPage(1)
          }}
        />
      }
    >
      <ActivityList
        query={events}
        onPage={setPage}
        actor={(event) => nameOf(event.actor_user_id) ?? event.actor_label ?? 'FleetPulse itself'}
      />
    </Panel>
  )
}
