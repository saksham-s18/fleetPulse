import { useState } from 'react'
import { api, call } from '@/api/client'
import { ApiError } from '@/api/errors'
import { useChange } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { changedValues, EntityForm, type FieldGroup } from '@/components/Form'
import { Facts, Panel } from '@/components/Page'
import { Picker, type Choice } from '@/components/Picker'
import { duration, humanize, MISSING } from '@/lib/format'

type SettingName = keyof Schemas['OrganizationSettings']
type ProfileName = 'name' | 'contact_email' | 'contact_phone' | 'country'

export function Settings() {
  const { can, organization, settings } = useAccess()
  const update = can('organization:update')
  return (
    <div className="columns columns--even">
      <Panel title="Profile">{update ? <ProfileForm /> : <Profile />}</Panel>
      <div className="stack">
        <Panel title="How FleetPulse behaves">
          {update ? (
            <SettingsForm />
          ) : (
            <Facts
              facts={[
                ['Time zone', settings.timezone],
                ['Distances in', settings.distance_unit === 'mi' ? 'Miles' : 'Kilometres'],
                ['Position is stale after', duration(settings.gps_stale_after_seconds)],
                ['Device is offline after', duration(settings.device_offline_after_seconds)],
                ['Licence warning', `${settings.license_expiry_warning_days} days ahead`],
                ['Invitations are valid for', duration(settings.invitation_ttl_hours * 3600)],
                [
                  'Suspicious after',
                  `${settings.suspicious_auth_failure_threshold} failures a day`,
                ],
              ]}
            />
          )}
        </Panel>
        <Belonging key={organization.id} />
      </div>
    </div>
  )
}

function Profile() {
  const { organization, format } = useAccess()
  return (
    <Facts
      facts={[
        ['Name', organization.name],
        ['Identifier', organization.slug],
        ['Contact e-mail', organization.contact_email ?? MISSING],
        ['Contact phone', organization.contact_phone ?? MISSING],
        ['Country', organization.country ?? MISSING],
        ['Created', format.date(organization.created_at)],
      ]}
    />
  )
}

function ProfileForm() {
  const { organization, format, recheck } = useAccess()
  const save = useChange(
    (body: Schemas['OrganizationUpdate']) =>
      call(
        api.PATCH('/api/v1/organizations/{organization_id}', {
          params: { path: { organization_id: organization.id } },
          body,
        }),
      ),
    'Profile saved',
  )
  const initial = {
    name: organization.name,
    contact_email: organization.contact_email ?? '',
    contact_phone: organization.contact_phone ?? '',
    country: organization.country ?? '',
  }
  return (
    <EntityForm<ProfileName>
      groups={[
        {
          fields: [
            { name: 'name', label: 'Name', required: true, maxLength: 200, wide: true },
            {
              name: 'contact_email',
              label: 'Contact e-mail',
              kind: 'email',
              maxLength: 320,
              wide: true,
            },
            { name: 'contact_phone', label: 'Contact phone', kind: 'tel', maxLength: 32 },
            {
              name: 'country',
              label: 'Country',
              maxLength: 2,
              hint: 'Two capital letters, e.g. DE',
            },
          ],
        },
      ]}
      initial={initial}
      action="Save profile"
      onSubmit={async (values) => {
        const changed = Object.entries(changedValues(initial, values))
        if (changed.length === 0) return
        await save.mutateAsync(
          Object.fromEntries(changed.map(([name, value]) => [name, value || null])),
        )
        recheck()
      }}
    >
      <p className="muted">
        Its permanent identifier is {organization.slug}. Created{' '}
        {format.date(organization.created_at)}.
      </p>
    </EntityForm>
  )
}

/** All time zones that the browser knows, and the one in use. */
function timezones(current: string) {
  const names = new Set([current, 'UTC', ...Intl.supportedValuesOf('timeZone')])
  return [...names].sort().map((name) => ({ value: name, label: name }))
}

function settingFields(timezone: string): FieldGroup<SettingName>[] {
  const number = (name: SettingName, label: string, min: number, max: number, hint?: string) => ({
    name,
    label,
    kind: 'number' as const,
    required: true,
    min,
    max,
    step: 1,
    ...(hint ? { hint } : {}),
  })
  return [
    {
      fields: [
        {
          name: 'timezone',
          label: 'Time zone',
          kind: 'select',
          required: true,
          options: timezones(timezone),
        },
        {
          name: 'distance_unit',
          label: 'Distances in',
          kind: 'select',
          required: true,
          options: [
            { value: 'km', label: 'Kilometres' },
            { value: 'mi', label: 'Miles' },
          ],
        },
        number('gps_stale_after_seconds', 'Position is stale after (seconds)', 10, 86_400),
        number(
          'device_offline_after_seconds',
          'Device is offline after (seconds)',
          10,
          604_800,
          'Not less than for a stale position',
        ),
        number('license_expiry_warning_days', 'Licence warning (days ahead)', 0, 365),
        number('invitation_ttl_hours', 'Invitations are valid for (hours)', 1, 720),
        number(
          'suspicious_auth_failure_threshold',
          'Device is suspicious after (failed sign-ins)',
          1,
          1000,
          'Counted over 24 hours',
        ),
      ],
    },
  ]
}

function SettingsForm() {
  const { organization, settings, recheck } = useAccess()
  const save = useChange(
    (body: Schemas['OrganizationSettingsUpdate']) =>
      call(
        api.PATCH('/api/v1/organizations/{organization_id}/settings', {
          params: { path: { organization_id: organization.id } },
          body,
        }),
      ),
    'Settings saved',
  )
  const initial = Object.fromEntries(
    Object.entries(settings).map(([name, value]) => [name, String(value)]),
  ) as Record<SettingName, string>
  return (
    <EntityForm<SettingName>
      groups={settingFields(settings.timezone)}
      initial={initial}
      action="Save settings"
      onSubmit={async (values) => {
        const changed = Object.entries(changedValues(initial, values))
        if (changed.length === 0) return
        await save.mutateAsync(
          Object.fromEntries(
            changed.map(([name, value]) => [
              name,
              name === 'timezone' || name === 'distance_unit' ? value : Number(value),
            ]),
          ),
        )
        recheck()
      }}
    />
  )
}

/** Giving up, handing over and closing: what ends somebody's part in the organization. */
function Belonging() {
  const { can, role, organization, recheck } = useAccess()
  const [open, setOpen] = useState<'leave' | 'transfer' | 'close' | null>(null)
  const close = () => setOpen(null)
  const params = { path: { organization_id: organization.id } }
  // Access through a platform role is not a membership that could be given up.
  if (role === null) return null
  return (
    <Panel title="Your membership">
      <p>You are {humanize(role).toLowerCase()} of this organization.</p>
      <div className="actions actions--spaced">
        <Button onClick={() => setOpen('leave')}>Leave organization</Button>
        {can('organization:own') && (
          <>
            <Button onClick={() => setOpen('transfer')}>Transfer ownership</Button>
            <Button look="danger" onClick={() => setOpen('close')}>
              Close organization
            </Button>
          </>
        )}
      </div>
      {open === 'leave' && (
        <ConfirmDialog
          title={`Leave ${organization.name}?`}
          action="Leave"
          danger
          onConfirm={async () => {
            await call(api.POST('/api/v1/organizations/{organization_id}/leave', { params }))
            recheck()
          }}
          onClose={close}
        >
          You lose access at once and need a new invitation to come back. The last owner cannot
          leave: transfer the ownership first.
        </ConfirmDialog>
      )}
      {open === 'transfer' && <TransferDialog onClose={close} />}
      {open === 'close' && <CloseDialog onClose={close} />}
    </Panel>
  )
}

function TransferDialog({ onClose }: { onClose: () => void }) {
  const { organization, user, recheck } = useAccess()
  const [chosen, setChosen] = useState('')
  const path = { organization_id: organization.id }
  const transfer = useChange(
    (membership_id: string) =>
      call(
        api.POST('/api/v1/organizations/{organization_id}/ownership-transfer', {
          params: { path },
          body: { membership_id },
        }),
      ),
    ({ email }) => `${email} is an owner now, and you are an admin`,
  )
  return (
    <Dialog title={`Transfer ${organization.name}`} onClose={onClose}>
      <EntityForm
        groups={[]}
        action="Transfer ownership"
        onCancel={onClose}
        onSubmit={async () => {
          await transfer.mutateAsync(chosen)
          onClose()
          recheck()
        }}
      >
        <p>The member you choose becomes an owner, and you become an admin.</p>
        <Picker
          label="New owner"
          source={['members', 'heirs']}
          none="There is nobody else yet. Invite somebody first."
          value={chosen}
          onChange={setChosen}
          find={(q, signal) =>
            call(
              api.GET('/api/v1/organizations/{organization_id}/members', {
                signal,
                params: { path, query: { q, status: 'active', page_size: 20 } },
              }),
            ).then((page) =>
              page.items
                .filter((member) => member.user_id !== user.id)
                .map<Choice>((member) => ({
                  id: member.id,
                  label: member.email,
                  note: humanize(member.role),
                  disabled: member.role === 'owner',
                })),
            )
          }
        />
      </EntityForm>
    </Dialog>
  )
}

function CloseDialog({ onClose }: { onClose: () => void }) {
  const { organization, recheck } = useAccess()
  return (
    <Dialog title={`Close ${organization.name}?`} onClose={onClose} narrow>
      <EntityForm
        groups={[
          {
            fields: [
              {
                name: 'typed',
                label: `Type ${organization.name} to confirm`,
                required: true,
                maxLength: 200,
                wide: true,
              },
              { name: 'reason', label: 'Reason', maxLength: 300, wide: true },
            ],
          },
        ]}
        action="Close organization"
        onCancel={onClose}
        onSubmit={async ({ typed, reason }) => {
          if (typed.trim() !== organization.name)
            throw new ApiError(422, 'mismatch', 'That does not match the name.')
          await call(
            api.POST('/api/v1/organizations/{organization_id}/close', {
              params: { path: { organization_id: organization.id } },
              body: reason ? { reason } : {},
            }),
          )
          recheck()
        }}
      >
        <p>
          Everybody loses access at once, devices can no longer report, and open invitations stop
          working. The data is kept, but only the operator of this FleetPulse installation can open
          the organization again.
        </p>
      </EntityForm>
    </Dialog>
  )
}
