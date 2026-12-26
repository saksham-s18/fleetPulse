import { useState } from 'react'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { EntityForm } from '@/components/Form'
import { Panel } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { humanize } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { ROLE_ABOUT, roleOptions, useManagedRoles, type Member, type Role } from './roles'

const ROLES = Object.keys(ROLE_ABOUT) as Role[]

export function Members() {
  const { can, user, organization, format } = useAccess()
  const managed = useManagedRoles()
  const { values, page, active, update, setPage } = useFilters(['q', 'role', 'status'])
  const [open, setOpen] = useState<{ kind: 'role' | 'suspend' | 'remove'; member: Member } | null>(
    null,
  )
  const close = () => setOpen(null)
  const path = { organization_id: organization.id }
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    role: given<Role>(values.role),
    status: given<Schemas['MembershipStatus']>(values.status),
  }
  const members = useRead(
    ['members', 'list', query],
    (signal) =>
      call(
        api.GET('/api/v1/organizations/{organization_id}/members', {
          signal,
          params: { path, query },
        }),
      ),
    { keep: true },
  )
  const of = (member: Member) => ({ params: { path: { ...path, membership_id: member.id } } })
  const activate = useCommand(
    (member: Member) =>
      call(
        api.POST(
          '/api/v1/organizations/{organization_id}/members/{membership_id}/activate',
          of(member),
        ),
      ),
    ({ email }) => `${email} has access again`,
  )
  const suspend = useChange(
    (member: Member) =>
      call(
        api.POST(
          '/api/v1/organizations/{organization_id}/members/{membership_id}/deactivate',
          of(member),
        ),
      ),
    ({ email }) => `${email} no longer has access`,
  )
  const remove = useChange(
    (member: Member) =>
      call(
        api.DELETE('/api/v1/organizations/{organization_id}/members/{membership_id}', of(member)),
      ),
    (_, { email }) => `${email} was removed`,
  )

  function actions(member: Member) {
    if (member.user_id === user.id) return <span className="muted">You</span>
    if (!managed.includes(member.role)) return null
    const about = <span className="visually-hidden"> of {member.email}</span>
    return (
      <span className="actions">
        <Button small onClick={() => setOpen({ kind: 'role', member })}>
          Change role{about}
        </Button>
        {member.status === 'active' ? (
          <Button small onClick={() => setOpen({ kind: 'suspend', member })}>
            Suspend{about}
          </Button>
        ) : (
          <Button small disabled={activate.busy} onClick={() => activate.run(member)}>
            Reactivate{about}
          </Button>
        )}
        <Button small onClick={() => setOpen({ kind: 'remove', member })}>
          Remove{about}
        </Button>
      </span>
    )
  }

  return (
    <>
      <div className="filters">
        <SearchFilter
          label="E-mail"
          value={values.q}
          maxLength={100}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Role"
          value={values.role}
          options={roleOptions(ROLES)}
          onChange={(role) => update({ role })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('membership')}
          onChange={(status) => update({ status })}
        />
      </div>
      <Panel
        title="Members"
        flush
        actions={
          can('member:manage') && (
            <ButtonLink look="primary" to="/organization/invitations">
              Invite somebody
            </ButtonLink>
          )
        }
      >
        <QueryView query={members}>
          {(data) =>
            data.items.length === 0 ? (
              <Empty
                title={active ? 'No member matches these filters' : 'No members'}
                action={
                  active && (
                    <Button onClick={() => update({ q: '', role: '', status: '' })}>
                      Clear filters
                    </Button>
                  )
                }
              />
            ) : (
              <>
                <Table
                  caption="Members"
                  rows={data.items}
                  rowKey={(member) => member.id}
                  columns={[
                    { header: 'E-mail', cell: (member) => member.email },
                    { header: 'Role', cell: (member) => humanize(member.role) },
                    {
                      header: 'Status',
                      cell: (member) => (
                        <>
                          <Status of="membership" value={member.status} />
                          {!member.account_active && (
                            <div className="muted">The account itself is blocked</div>
                          )}
                        </>
                      ),
                    },
                    {
                      header: 'Last sign-in',
                      cell: (member) =>
                        member.last_login_at ? format.dateTime(member.last_login_at) : 'Never',
                    },
                    { header: 'Member since', cell: (member) => format.date(member.joined_at) },
                    ...(can('member:manage') ? [{ header: '', cell: actions }] : []),
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['member', 'members']} />
              </>
            )
          }
        </QueryView>
      </Panel>
      {open?.kind === 'role' && (
        <RoleDialog member={open.member} managed={managed} onClose={close} />
      )}
      {open?.kind === 'suspend' && (
        <ConfirmDialog
          title={`Suspend ${open.member.email}?`}
          action="Suspend member"
          danger
          onConfirm={() => suspend.mutateAsync(open.member)}
          onClose={close}
        >
          They lose access to {organization.name} at once and keep their role for when you
          reactivate them. Their other organizations are not affected.
        </ConfirmDialog>
      )}
      {open?.kind === 'remove' && (
        <ConfirmDialog
          title={`Remove ${open.member.email}?`}
          action="Remove member"
          danger
          onConfirm={() => remove.mutateAsync(open.member)}
          onClose={close}
        >
          They lose access to {organization.name} at once. To come back, they need a new invitation.
          What they did stays in the activity.
        </ConfirmDialog>
      )}
    </>
  )
}

function RoleDialog({
  member,
  managed,
  onClose,
}: {
  member: Member
  managed: readonly Role[]
  onClose: () => void
}) {
  const { organization } = useAccess()
  const save = useChange(
    (role: Role) =>
      call(
        api.PATCH('/api/v1/organizations/{organization_id}/members/{membership_id}', {
          params: { path: { organization_id: organization.id, membership_id: member.id } },
          body: { role },
        }),
      ),
    ({ email, role }) => `${email} is now ${humanize(role).toLowerCase()}`,
  )
  return (
    <Dialog title={`Role of ${member.email}`} onClose={onClose}>
      <EntityForm
        groups={[
          {
            fields: [
              {
                name: 'role',
                label: 'Role',
                kind: 'select',
                required: true,
                wide: true,
                options: roleOptions(managed),
                hint: 'It applies from their next click.',
              },
            ],
          },
        ]}
        initial={{ role: member.role }}
        action="Save role"
        onCancel={onClose}
        onSubmit={async ({ role }) => {
          await save.mutateAsync(role as Role)
          onClose()
        }}
      >
        <RoleGuide roles={managed} />
      </EntityForm>
    </Dialog>
  )
}

export function RoleGuide({ roles }: { roles: readonly Role[] }) {
  return (
    <dl className="facts">
      {roles.map((role) => (
        <div key={role}>
          <dt>{humanize(role)}</dt>
          <dd>{ROLE_ABOUT[role]}</dd>
        </div>
      ))}
    </dl>
  )
}
